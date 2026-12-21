//! Catalog metrics.
//!
//! Provides metrics for catalog operations including GC, compaction, and CAS retries.
//! These metrics complement the structured logging approach already in place.

use arco_core::CatalogDomain;
use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};

use crate::state_store::{MaintenanceKind, PurgedCounts};

// ============================================================================
// GC Metrics
// ============================================================================

/// GC objects deleted counter.
pub const GC_OBJECTS_DELETED: &str = "arco_gc_objects_deleted_total";

/// GC bytes reclaimed counter.
pub const GC_BYTES_RECLAIMED: &str = "arco_gc_bytes_reclaimed_total";

/// GC run duration histogram.
pub const GC_RUN_DURATION: &str = "arco_gc_run_duration_seconds";

/// GC errors counter.
pub const GC_ERRORS: &str = "arco_gc_errors_total";

// ============================================================================
// CAS Metrics
// ============================================================================

/// CAS retry counter.
pub const CAS_RETRY: &str = "cas_retry_total";

// ============================================================================
// Idempotency Metrics
// ============================================================================

/// Idempotency check result counter.
pub const IDEMPOTENCY_CHECK: &str = "arco_idempotency_check_total";

/// Idempotency marker takeover counter.
pub const IDEMPOTENCY_TAKEOVER: &str = "arco_idempotency_takeover_total";

// ============================================================================
// Storage Inventory Metrics
// ============================================================================

/// Storage objects by prefix.
pub const STORAGE_OBJECTS_TOTAL: &str = "arco_storage_objects_total";

/// Storage bytes by prefix.
pub const STORAGE_BYTES_TOTAL: &str = "arco_storage_bytes_total";

// ============================================================================
// Event Writer Metrics
// ============================================================================

/// Event writer writes counter.
pub const EVENT_WRITER_WRITTEN: &str = "arco_event_writer_written_total";

/// Event writer bytes written counter.
pub const EVENT_WRITER_BYTES: &str = "arco_event_writer_bytes_written_total";

/// Event writer sequence allocation counter.
pub const EVENT_WRITER_SEQUENCE: &str = "arco_event_writer_sequence_allocation_total";

// ============================================================================
// Read Model and Enforcement Cache Metrics
// ============================================================================

/// Catalog read model cache hit counter.
pub const CATALOG_READ_MODEL_CACHE_HIT: &str = "arco_catalog_read_model_cache_hit_total";

/// Catalog read model cache miss counter.
pub const CATALOG_READ_MODEL_CACHE_MISS: &str = "arco_catalog_read_model_cache_miss_total";

/// Catalog read model refresh duration histogram.
pub const CATALOG_READ_MODEL_REFRESH_SECONDS: &str = "arco_catalog_read_model_refresh_seconds";

/// Storage-governance enforcement cache hit counter.
pub const STORAGE_GOVERNANCE_CACHE_HIT: &str = "arco_storage_governance_cache_hit_total";

/// Storage-governance enforcement cache miss counter.
pub const STORAGE_GOVERNANCE_CACHE_MISS: &str = "arco_storage_governance_cache_miss_total";

/// Storage-governance enforcement refresh duration histogram.
pub const STORAGE_GOVERNANCE_REFRESH_SECONDS: &str = "arco_storage_governance_refresh_seconds";

/// Authorization candidate rows consulted by the compiled-permission index.
pub const AUTHZ_INDEX_CANDIDATE_ROWS: &str = "arco_authz_index_candidate_rows";

// ============================================================================
// State-Store Control-Plane Metrics (object-store control store, projections)
// ============================================================================
//
// Emitted by the control store (state_store/control_mvp.rs: commit_inner for
// CAS publish outcomes, L0 segment count, and maintenance backpressure;
// replay_manifest for replay duration and bytes; validate_raw_checksum_for
// for read integrity failures; ambiguous_authority_outcome_for for ambiguous
// outcomes), by the durable maintenance worker
// (state_store/control_mvp/maintenance.rs: record_publication, once per
// confirmed head CAS, for publications by kind and retention-purged rows by
// reason) and by the projection outbox worker
// (state_store/projection_outbox_acks.rs: drain_at_incarnation for publishes,
// backlog for watermark lag and age, trim_acked for trimmed outbox records).
// Alert rules in monitoring/alerts.yaml reference these code-owned names.

/// Control-store pointer CAS publish attempts counter (label: domain).
pub const STATE_STORE_CAS_PUBLISH: &str = "arco_state_store_cas_publish_total";

/// Control-store pointer CAS publish failures counter (labels: domain, reason).
pub const STATE_STORE_CAS_PUBLISH_FAILURES: &str = "arco_state_store_cas_publish_failures_total";

/// Control-store manifest-reachable replay duration histogram (label: domain).
pub const STATE_STORE_REPLAY_DURATION: &str = "arco_state_store_replay_duration_seconds";

/// Control-store manifest-reachable replay bytes gauge (label: domain).
pub const STATE_STORE_REPLAY_BYTES: &str = "arco_state_store_replay_bytes";

/// Control-store fail-closed read integrity failures counter
/// (labels: domain, artifact).
pub const STATE_STORE_READ_INTEGRITY_FAILURES: &str =
    "arco_state_store_read_integrity_failures_total";

/// Projection watermark lag in logical sequences (labels: domain, consumer).
pub const STATE_STORE_PROJECTION_WATERMARK_LAG: &str =
    "arco_state_store_projection_watermark_lag_sequences";

/// Projection watermark age in seconds since last publish
/// (labels: domain, consumer).
pub const STATE_STORE_PROJECTION_WATERMARK_AGE: &str =
    "arco_state_store_projection_watermark_age_seconds";

/// Projection publish counter (labels: domain, consumer).
pub const STATE_STORE_PROJECTION_PUBLISH: &str = "arco_state_store_projection_publish_total";

/// Commits refused because L0 maintenance has not caught up (label: domain).
pub const STATE_STORE_MAINTENANCE_BACKPRESSURE: &str =
    "arco_state_store_maintenance_backpressure_total";

/// Authority writes whose outcome could not be reconciled (label: domain).
pub const STATE_STORE_AMBIGUOUS_OUTCOMES: &str = "arco_state_store_ambiguous_outcomes_total";

/// L0 segments carried by the latest candidate manifest gauge (label: domain).
pub const STATE_STORE_L0_SEGMENTS: &str = "arco_state_store_l0_segments";

/// Durable maintenance publications counter (labels: domain, kind in
/// {`consolidation`, `retention_horizon`}).
///
/// Counted at most once per publication, by the invocation whose
/// progress-selector CAS advanced the job to `Published`; a publication
/// whose selector PUT persisted but reported an error is never counted.
pub const STATE_STORE_MAINTENANCE_PUBLISHED: &str = "arco_state_store_maintenance_published_total";

/// Rows purged by published retention horizon certificates counter
/// (labels: domain, reason in {`expired`, `tombstone`}), under the same
/// at-most-once accounting as the publications counter.
pub const STATE_STORE_RETENTION_PURGED_ROWS: &str = "arco_state_store_retention_purged_rows_total";

/// Acknowledged projection outbox records removed by trim commits counter
/// (labels: domain, consumer).
pub const STATE_STORE_OUTBOX_TRIMMED_RECORDS: &str =
    "arco_control_store_outbox_trimmed_records_total";

// ============================================================================
// ADR-034 Repair Metrics
// ============================================================================

/// Reconciler issues discovered by domain/type.
pub const RECONCILER_ISSUES: &str = "arco_catalog_reconciler_issues_total";

/// Reconciler repair attempts by domain/type/status.
pub const RECONCILER_REPAIRS: &str = "arco_catalog_reconciler_repairs_total";

/// Automated repair executor runs by domain/mode/scope/status.
pub const REPAIR_AUTOMATION_RUNS: &str = "arco_catalog_repair_automation_runs_total";

/// Automated repair executor findings discovered per domain/mode/scope.
pub const REPAIR_AUTOMATION_FINDINGS: &str = "arco_catalog_repair_automation_findings_total";

/// Current repair backlog size by tenant/workspace/domain/mode/scope.
pub const REPAIR_BACKLOG_COUNT: &str = "arco_catalog_repair_backlog_count";

/// Age in seconds of the current repair backlog by tenant/workspace/domain/mode/scope.
pub const REPAIR_BACKLOG_AGE_SECONDS: &str = "arco_catalog_repair_backlog_age_seconds";

/// Automated repair completion latency histogram.
pub const REPAIR_COMPLETION_LATENCY_SECONDS: &str =
    "arco_catalog_repair_completion_latency_seconds";

/// Repeated repair-needed detections for the same tenant/workspace/domain/mode/scope.
pub const REPAIR_REPEAT_FINDINGS_TOTAL: &str = "arco_catalog_repair_repeat_findings_total";

// ============================================================================
// Metastore Ledger Metrics
// ============================================================================

/// Metastore ledger head refusals (labels: operation, reason).
///
/// `operation` is `latest_watermark` or `append`. Latest-watermark reasons
/// are `in_flight`, `age_unknown`, `slot_mismatch`, `settle_span_exceeded`,
/// `storage_error`, `reservation_unresolved` (a slot is reserved with neither a
/// matching intent nor an event; only the offline repair resolves it),
/// `settle_race` (a concurrent writer or settler changed the
/// head under the settlement; the next read settles again) and
/// `integrity_error` (a ledger marker does not parse, or the latest watermark
/// conflicts with the settled ledger); append reasons are
/// `sequence_reserved`, `event_conflict`, `append_aborted`,
/// `watermark_pending` and `storage_error`.
///
/// [`register_metrics`] creates every `latest_watermark` series at zero.
pub const METASTORE_LEDGER_REJECTIONS: &str = "arco_metastore_ledger_rejections_total";

/// Every `reason` of a refused `latest_watermark` read: the
/// `MetastoreLedgerBlockReason` labels, then the settlement failures.
///
/// The alert rules take `increase()` over these series, which cannot see the
/// increment that creates a series, so [`register_metrics`] creates each one
/// at zero and a replica's first refusal is visible.
pub(crate) const METASTORE_LEDGER_READ_REJECTION_REASONS: [&str; 8] = [
    "in_flight",
    "age_unknown",
    "slot_mismatch",
    "settle_span_exceeded",
    "reservation_unresolved",
    "storage_error",
    "settle_race",
    "integrity_error",
];

/// Metastore ledger head settlement steps (labels: action, trigger).
///
/// `action` is `rolled_forward`, `aborted` or `reservation_restored`;
/// `trigger` is `reader`, `writer` or `operator`.
pub const METASTORE_LEDGER_REPAIRS: &str = "arco_metastore_ledger_repairs_total";

/// Compiled permission views that could not be resolved, so the request
/// denied closed (labels: surface, reason).
pub const AUTHZ_PERMISSION_VIEW_UNAVAILABLE: &str = "arco_authz_permission_view_unavailable_total";

// ============================================================================
// Metric Registration
// ============================================================================

/// Registers all catalog metric descriptions, and creates every
/// `latest_watermark` series of [`METASTORE_LEDGER_REJECTIONS`] at zero so
/// that alert rules see a replica's first refusal.
///
/// Call this once at application startup after initializing the metrics
/// recorder. A later call keeps the counts already recorded.
#[allow(
    clippy::too_many_lines,
    reason = "keeping registration in one function makes the complete metric inventory auditable"
)]
pub fn register_metrics() {
    describe_counter!(GC_OBJECTS_DELETED, "Total objects deleted by GC");
    describe_counter!(GC_BYTES_RECLAIMED, "Total bytes reclaimed by GC");
    describe_histogram!(GC_RUN_DURATION, "Duration of GC runs in seconds");
    describe_counter!(GC_ERRORS, "Total GC errors encountered");
    describe_counter!(CAS_RETRY, "Total CAS retry attempts");
    describe_counter!(EVENT_WRITER_WRITTEN, "Total events written by EventWriter");
    describe_counter!(EVENT_WRITER_BYTES, "Total bytes written by EventWriter");
    describe_counter!(
        EVENT_WRITER_SEQUENCE,
        "Total sequence allocation attempts by EventWriter"
    );
    describe_counter!(
        CATALOG_READ_MODEL_CACHE_HIT,
        "Total catalog read model cache hits"
    );
    describe_counter!(
        CATALOG_READ_MODEL_CACHE_MISS,
        "Total catalog read model cache misses"
    );
    describe_histogram!(
        CATALOG_READ_MODEL_REFRESH_SECONDS,
        "Catalog read model refresh latency in seconds"
    );
    describe_counter!(
        STORAGE_GOVERNANCE_CACHE_HIT,
        "Total storage governance cache hits"
    );
    describe_counter!(
        STORAGE_GOVERNANCE_CACHE_MISS,
        "Total storage governance cache misses"
    );
    describe_histogram!(
        STORAGE_GOVERNANCE_REFRESH_SECONDS,
        "Storage governance cache refresh latency in seconds"
    );
    describe_histogram!(
        AUTHZ_INDEX_CANDIDATE_ROWS,
        "Compiled authorization candidate rows considered per decision"
    );
    describe_gauge!(STORAGE_OBJECTS_TOTAL, "Total objects in storage by prefix");
    describe_gauge!(STORAGE_BYTES_TOTAL, "Total bytes in storage by prefix");
    describe_counter!(IDEMPOTENCY_CHECK, "Total idempotency checks by result");
    describe_counter!(
        IDEMPOTENCY_TAKEOVER,
        "Total idempotency marker takeover attempts by result"
    );
    describe_counter!(
        STATE_STORE_CAS_PUBLISH,
        "Total control-store pointer CAS publish attempts by domain"
    );
    describe_counter!(
        STATE_STORE_CAS_PUBLISH_FAILURES,
        "Total control-store pointer CAS publish failures by domain and reason"
    );
    describe_histogram!(
        STATE_STORE_REPLAY_DURATION,
        "Control-store manifest-reachable replay duration in seconds by domain"
    );
    describe_gauge!(
        STATE_STORE_REPLAY_BYTES,
        "Control-store manifest-reachable replay bytes by domain"
    );
    describe_counter!(
        STATE_STORE_READ_INTEGRITY_FAILURES,
        "Total control-store fail-closed read integrity failures by domain and artifact"
    );
    describe_gauge!(
        STATE_STORE_PROJECTION_WATERMARK_LAG,
        "Projection watermark lag in logical sequences by domain and consumer"
    );
    describe_gauge!(
        STATE_STORE_PROJECTION_WATERMARK_AGE,
        "Projection watermark age in seconds since last publish by domain and consumer"
    );
    describe_counter!(
        STATE_STORE_PROJECTION_PUBLISH,
        "Total projection publishes by domain and consumer"
    );
    describe_counter!(
        STATE_STORE_MAINTENANCE_BACKPRESSURE,
        "Total control-store commits refused under L0 maintenance backpressure by domain"
    );
    describe_counter!(
        STATE_STORE_AMBIGUOUS_OUTCOMES,
        "Total control-store authority writes with an unreconciled ambiguous outcome by domain"
    );
    describe_gauge!(
        STATE_STORE_L0_SEGMENTS,
        "L0 segments carried by the latest control-store candidate manifest by domain"
    );
    describe_counter!(
        STATE_STORE_MAINTENANCE_PUBLISHED,
        "Total durable maintenance publications confirmed by head CAS by domain and kind"
    );
    describe_counter!(
        STATE_STORE_RETENTION_PURGED_ROWS,
        "Total rows purged by published retention horizon certificates by domain and reason"
    );
    describe_counter!(
        STATE_STORE_OUTBOX_TRIMMED_RECORDS,
        "Total acknowledged projection outbox records removed by trim commits by domain and consumer"
    );
    describe_counter!(
        RECONCILER_ISSUES,
        "Total catalog reconciler issues discovered by domain and issue type"
    );
    describe_counter!(
        RECONCILER_REPAIRS,
        "Total catalog reconciler repair attempts by domain, issue type, and outcome"
    );
    describe_counter!(
        REPAIR_AUTOMATION_RUNS,
        "Total automated catalog repair executor runs by domain, mode, scope, and status"
    );
    describe_counter!(
        REPAIR_AUTOMATION_FINDINGS,
        "Total automated catalog repair executor findings by domain, mode, and scope"
    );
    describe_gauge!(
        REPAIR_BACKLOG_COUNT,
        "Current automated catalog repair backlog count by tenant, workspace, domain, mode, and scope"
    );
    describe_gauge!(
        REPAIR_BACKLOG_AGE_SECONDS,
        "Current automated catalog repair backlog age in seconds by tenant, workspace, domain, mode, and scope"
    );
    describe_histogram!(
        REPAIR_COMPLETION_LATENCY_SECONDS,
        "Automated catalog repair executor completion latency in seconds"
    );
    describe_counter!(
        REPAIR_REPEAT_FINDINGS_TOTAL,
        "Repeated automated catalog repair-needed detections by tenant, workspace, domain, mode, and scope"
    );
    describe_counter!(
        METASTORE_LEDGER_REJECTIONS,
        "Total metastore ledger head refusals by operation and reason"
    );
    describe_counter!(
        METASTORE_LEDGER_REPAIRS,
        "Total metastore ledger head settlement steps by action and trigger"
    );
    describe_counter!(
        AUTHZ_PERMISSION_VIEW_UNAVAILABLE,
        "Total compiled permission views that could not be resolved by surface and reason"
    );
    for reason in METASTORE_LEDGER_READ_REJECTION_REASONS {
        metastore_ledger_rejections("latest_watermark", reason).increment(0);
    }
}

// ============================================================================
// GC Metric Recording
// ============================================================================

/// Records GC completion metrics.
pub fn record_gc_completion(
    phase: &str,
    objects_deleted: u64,
    bytes_reclaimed: u64,
    duration_secs: f64,
) {
    let labels = [("phase", phase.to_string())];

    counter!(GC_OBJECTS_DELETED, &labels).increment(objects_deleted);
    counter!(GC_BYTES_RECLAIMED, &labels).increment(bytes_reclaimed);
    histogram!(GC_RUN_DURATION, &labels).record(duration_secs);
}

/// Records a GC error.
pub fn record_gc_error(phase: &str) {
    counter!(GC_ERRORS, "phase" => phase.to_string()).increment(1);
}

// ============================================================================
// CAS Metric Recording
// ============================================================================

/// Records a CAS retry attempt.
pub fn record_cas_retry(operation: &str) {
    counter!(CAS_RETRY, "operation" => operation.to_string()).increment(1);
}

// ============================================================================
// Event Writer Metric Recording
// ============================================================================

/// Records an event write (success or duplicate).
pub fn inc_event_writer_written(domain: CatalogDomain, status: &str) {
    counter!(
        EVENT_WRITER_WRITTEN,
        "domain" => domain.as_str().to_string(),
        "status" => status.to_string()
    )
    .increment(1);
}

/// Records bytes written by the event writer.
pub fn add_event_writer_bytes_written(domain: CatalogDomain, bytes: u64) {
    counter!(EVENT_WRITER_BYTES, "domain" => domain.as_str().to_string()).increment(bytes);
}

/// Records a sequence allocation attempt.
pub fn inc_event_writer_sequence_allocation(status: &str) {
    counter!(EVENT_WRITER_SEQUENCE, "status" => status.to_string()).increment(1);
}

// ============================================================================
// Read Model and Enforcement Cache Recording
// ============================================================================

/// Records a catalog read model cache hit.
pub fn inc_catalog_read_model_cache_hit() {
    counter!(CATALOG_READ_MODEL_CACHE_HIT).increment(1);
}

/// Records a catalog read model cache miss.
pub fn inc_catalog_read_model_cache_miss() {
    counter!(CATALOG_READ_MODEL_CACHE_MISS).increment(1);
}

/// Records catalog read model refresh latency.
pub fn record_catalog_read_model_refresh(duration_secs: f64) {
    histogram!(CATALOG_READ_MODEL_REFRESH_SECONDS).record(duration_secs);
}

/// Records a storage-governance cache hit.
pub fn inc_storage_governance_cache_hit() {
    counter!(STORAGE_GOVERNANCE_CACHE_HIT).increment(1);
}

/// Records a storage-governance cache miss.
pub fn inc_storage_governance_cache_miss() {
    counter!(STORAGE_GOVERNANCE_CACHE_MISS).increment(1);
}

/// Records storage-governance cache refresh latency.
pub fn record_storage_governance_refresh(duration_secs: f64) {
    histogram!(STORAGE_GOVERNANCE_REFRESH_SECONDS).record(duration_secs);
}

/// Records compiled authorization candidate-row fanout.
#[allow(clippy::cast_precision_loss)]
pub fn record_authz_index_candidate_rows(rows: usize) {
    histogram!(AUTHZ_INDEX_CANDIDATE_ROWS).record(rows as f64);
}

// ============================================================================
// Storage Inventory Recording
// ============================================================================

/// Records storage inventory metrics by prefix.
#[allow(clippy::cast_precision_loss)]
pub fn record_storage_inventory(prefix: &str, objects: u64, bytes: u64) {
    gauge!(
        STORAGE_OBJECTS_TOTAL,
        "prefix" => prefix.to_string()
    )
    .set(objects as f64);
    gauge!(STORAGE_BYTES_TOTAL, "prefix" => prefix.to_string()).set(bytes as f64);
}

// ============================================================================
// Idempotency Metric Recording
// ============================================================================

/// Records an idempotency check result.
pub fn record_idempotency_check(operation: &str, result: &str) {
    counter!(
        IDEMPOTENCY_CHECK,
        "operation" => operation.to_string(),
        "result" => result.to_string()
    )
    .increment(1);
}

/// Records an idempotency marker takeover attempt.
pub fn record_idempotency_takeover(operation: &str, result: &str) {
    counter!(
        IDEMPOTENCY_TAKEOVER,
        "operation" => operation.to_string(),
        "result" => result.to_string()
    )
    .increment(1);
}

// ============================================================================
// State-Store Control-Plane Recording
// ============================================================================

/// Records one control-store head pointer CAS publish attempt.
///
/// `outcome` is `success`, `cas_lost`, `stale_epoch`, `transport`, `integrity`,
/// or `ambiguous`; anything but `success` also counts as a failure by reason.
pub fn record_state_store_cas_publish(domain: &str, outcome: &str) {
    counter!(STATE_STORE_CAS_PUBLISH, "domain" => domain.to_string()).increment(1);
    if outcome != "success" {
        counter!(
            STATE_STORE_CAS_PUBLISH_FAILURES,
            "domain" => domain.to_string(),
            "reason" => outcome.to_string()
        )
        .increment(1);
    }
}

/// Records one manifest-reachable replay: wall time and declared bytes.
#[allow(clippy::cast_precision_loss)]
pub fn record_state_store_replay(domain: &str, seconds: f64, bytes: u64) {
    histogram!(STATE_STORE_REPLAY_DURATION, "domain" => domain.to_string()).record(seconds);
    gauge!(STATE_STORE_REPLAY_BYTES, "domain" => domain.to_string()).set(bytes as f64);
}

/// Records one fail-closed read integrity failure for an artifact kind.
pub fn record_state_store_integrity_failure(domain: &str, artifact: &str) {
    counter!(
        STATE_STORE_READ_INTEGRITY_FAILURES,
        "domain" => domain.to_string(),
        "artifact" => artifact.to_string()
    )
    .increment(1);
}

/// Records one commit refused under L0 maintenance backpressure.
pub fn record_state_store_backpressure(domain: &str) {
    counter!(STATE_STORE_MAINTENANCE_BACKPRESSURE, "domain" => domain.to_string()).increment(1);
}

/// Records one authority write whose outcome could not be reconciled.
pub fn record_state_store_ambiguous(domain: &str) {
    counter!(STATE_STORE_AMBIGUOUS_OUTCOMES, "domain" => domain.to_string()).increment(1);
}

/// Sets the L0 segment count carried by the latest candidate manifest.
#[allow(clippy::cast_precision_loss)]
pub fn record_state_store_l0_segments(domain: &str, n: u64) {
    gauge!(STATE_STORE_L0_SEGMENTS, "domain" => domain.to_string()).set(n as f64);
}

/// Records one durably acknowledged projection publish.
pub fn record_projection_publish(domain: &str, consumer: &str) {
    counter!(
        STATE_STORE_PROJECTION_PUBLISH,
        "domain" => domain.to_string(),
        "consumer" => consumer.to_string()
    )
    .increment(1);
}

/// Sets the projection watermark lag (sequences) and age (seconds).
///
/// Age is zero while nothing is pending; otherwise it is the time since the
/// consumer's last recorded publish, so an idle domain never looks stale.
#[allow(clippy::cast_precision_loss)]
pub fn record_projection_watermark(domain: &str, consumer: &str, lag: u64, age_seconds: f64) {
    gauge!(
        STATE_STORE_PROJECTION_WATERMARK_LAG,
        "domain" => domain.to_string(),
        "consumer" => consumer.to_string()
    )
    .set(lag as f64);
    gauge!(
        STATE_STORE_PROJECTION_WATERMARK_AGE,
        "domain" => domain.to_string(),
        "consumer" => consumer.to_string()
    )
    .set(age_seconds);
}

/// Records one durable maintenance publication; the `kind` label is the
/// job kind's `snake_case` name.
pub fn record_maintenance_published(domain: &str, kind: MaintenanceKind) {
    counter!(
        STATE_STORE_MAINTENANCE_PUBLISHED,
        "domain" => domain.to_string(),
        "kind" => kind.as_str().to_string()
    )
    .increment(1);
}

/// Records the rows a published retention horizon certificate purged, by
/// reason. A zero count records nothing, so a reason with no purge has no
/// series.
pub fn record_retention_purged_rows(domain: &str, counts: PurgedCounts) {
    for (reason, count) in [
        ("expired", counts.expired_rows),
        ("tombstone", counts.tombstones),
    ] {
        if count == 0 {
            continue;
        }
        counter!(
            STATE_STORE_RETENTION_PURGED_ROWS,
            "domain" => domain.to_string(),
            "reason" => reason.to_string()
        )
        .increment(count);
    }
}

/// Records the acknowledged outbox records one trim commit removed from a
/// source domain. A zero count records nothing.
pub fn record_outbox_trimmed(domain: &str, consumer: &str, records: u64) {
    if records == 0 {
        return;
    }
    counter!(
        STATE_STORE_OUTBOX_TRIMMED_RECORDS,
        "domain" => domain.to_string(),
        "consumer" => consumer.to_string()
    )
    .increment(records);
}

// ============================================================================
// Metastore Ledger Metric Recording
// ============================================================================

/// Records one metastore ledger head refusal.
pub fn record_metastore_ledger_rejection(operation: &'static str, reason: &'static str) {
    metastore_ledger_rejections(operation, reason).increment(1);
}

/// The refusal series for one operation and reason, shared by registration
/// and recording so that both name the same series.
fn metastore_ledger_rejections(operation: &'static str, reason: &'static str) -> metrics::Counter {
    counter!(
        METASTORE_LEDGER_REJECTIONS,
        "operation" => operation,
        "reason" => reason
    )
}

/// Records one metastore ledger head settlement step.
pub fn record_metastore_ledger_repair(action: &'static str, trigger: &'static str) {
    counter!(
        METASTORE_LEDGER_REPAIRS,
        "action" => action,
        "trigger" => trigger
    )
    .increment(1);
}

/// Records one compiled permission view that could not be resolved.
pub fn record_permission_view_unavailable(surface: &'static str, reason: &'static str) {
    counter!(
        AUTHZ_PERMISSION_VIEW_UNAVAILABLE,
        "surface" => surface,
        "reason" => reason
    )
    .increment(1);
}

// ============================================================================
// ADR-034 Repair Metric Recording
// ============================================================================

/// Records a reconciler issue discovery.
pub fn record_reconciler_issue(domain: CatalogDomain, issue_type: &str, repairable: bool) {
    counter!(
        RECONCILER_ISSUES,
        "domain" => domain.as_str().to_string(),
        "issue_type" => issue_type.to_string(),
        "repairable" => repairable.to_string()
    )
    .increment(1);
}

/// Records a reconciler repair attempt or outcome.
pub fn record_reconciler_repair(domain: CatalogDomain, issue_type: &str, status: &str) {
    counter!(
        RECONCILER_REPAIRS,
        "domain" => domain.as_str().to_string(),
        "issue_type" => issue_type.to_string(),
        "status" => status.to_string()
    )
    .increment(1);
}

/// Records an automated repair executor run.
pub fn record_repair_automation_run(domain: CatalogDomain, mode: &str, scope: &str, status: &str) {
    counter!(
        REPAIR_AUTOMATION_RUNS,
        "domain" => domain.as_str().to_string(),
        "mode" => mode.to_string(),
        "scope" => scope.to_string(),
        "status" => status.to_string()
    )
    .increment(1);
}

/// Records findings discovered by the automated repair executor.
pub fn record_repair_automation_findings(
    domain: CatalogDomain,
    mode: &str,
    scope: &str,
    findings: u64,
) {
    counter!(
        REPAIR_AUTOMATION_FINDINGS,
        "domain" => domain.as_str().to_string(),
        "mode" => mode.to_string(),
        "scope" => scope.to_string()
    )
    .increment(findings);
}

/// Sets the current repair backlog count and age.
pub fn set_repair_backlog(
    domain: CatalogDomain,
    tenant_id: &str,
    workspace_id: &str,
    mode: &str,
    scope: &str,
    count: u64,
    age_seconds: f64,
) {
    #[allow(clippy::cast_precision_loss)]
    let count = count as f64;
    gauge!(
        REPAIR_BACKLOG_COUNT,
        "domain" => domain.as_str().to_string(),
        "mode" => mode.to_string(),
        "scope" => scope.to_string(),
        "tenant_id" => tenant_id.to_string(),
        "workspace_id" => workspace_id.to_string()
    )
    .set(count);
    gauge!(
        REPAIR_BACKLOG_AGE_SECONDS,
        "domain" => domain.as_str().to_string(),
        "mode" => mode.to_string(),
        "scope" => scope.to_string(),
        "tenant_id" => tenant_id.to_string(),
        "workspace_id" => workspace_id.to_string()
    )
    .set(age_seconds);
}

/// Records automated repair completion latency.
pub fn record_repair_completion_latency(
    domain: CatalogDomain,
    mode: &str,
    scope: &str,
    duration_secs: f64,
) {
    histogram!(
        REPAIR_COMPLETION_LATENCY_SECONDS,
        "domain" => domain.as_str().to_string(),
        "mode" => mode.to_string(),
        "scope" => scope.to_string()
    )
    .record(duration_secs);
}

/// Records that the same repair-needed backlog was seen again.
pub fn record_repair_repeat(
    domain: CatalogDomain,
    tenant_id: &str,
    workspace_id: &str,
    mode: &str,
    scope: &str,
) {
    counter!(
        REPAIR_REPEAT_FINDINGS_TOTAL,
        "domain" => domain.as_str().to_string(),
        "mode" => mode.to_string(),
        "scope" => scope.to_string(),
        "tenant_id" => tenant_id.to_string(),
        "workspace_id" => workspace_id.to_string()
    )
    .increment(1);
}

/// Reads one sample from a rendered Prometheus exposition by its exact
/// series prefix (name plus label set), for recorder-backed tests.
#[cfg(test)]
pub(crate) fn sample(rendered: &str, series: &str) -> Option<f64> {
    rendered.lines().find_map(|line| {
        line.strip_prefix(series)
            .and_then(|rest| rest.trim().parse().ok())
    })
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::expect_used,
        reason = "metric emission tests fail fast on fixture setup errors"
    )]

    use std::sync::Arc;

    use arco_core::{MemoryBackend, ScopedStorage};
    use metrics_exporter_prometheus::PrometheusBuilder;

    use super::sample;
    use crate::state_store::{
        ControlMvpStateStore, MaintenanceKind, PurgedCounts, StateScope, TxnOptions,
    };

    /// One control-store commit publishes its head once and carries one L0
    /// segment; the counters must be observable through the metrics facade.
    #[test]
    fn control_store_commit_emits_cas_publish_and_l0_segment_metrics() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let storage = ScopedStorage::new(
                    Arc::new(MemoryBackend::new()),
                    "metrics-tenant",
                    "metrics-workspace",
                )
                .expect("storage");
                let store = ControlMvpStateStore::new(
                    storage,
                    StateScope::new("metrics-tenant", "metrics-workspace", "catalog"),
                )
                .expect("store");
                store
                    .begin_control_txn(TxnOptions::default())
                    .await
                    .expect("begin")
                    .commit()
                    .await
                    .expect("commit");
            });
        });

        let rendered = recorder.handle().render();
        assert_eq!(
            Some(1.0),
            sample(
                &rendered,
                "arco_state_store_cas_publish_total{domain=\"catalog\"}"
            ),
            "{rendered}"
        );
        assert_eq!(
            Some(1.0),
            sample(
                &rendered,
                "arco_state_store_l0_segments{domain=\"catalog\"}"
            ),
            "{rendered}"
        );
        assert!(
            !rendered
                .lines()
                .any(|line| line.starts_with("arco_state_store_cas_publish_failures_total{")),
            "a successful publish records no failure: {rendered}"
        );
    }

    /// A reader that finds an append in flight records an `in_flight`
    /// refusal, and a reader that fences the abandoned slot records one
    /// reader abort.
    #[test]
    fn metastore_ledger_settlement_emits_repair_and_rejection_counters() {
        use arco_core::ControlPlaneScope;
        use arco_core::storage::WritePrecondition;
        use bytes::Bytes;

        use crate::metastore::events::LifecycleState;
        use crate::metastore::events::{
            MetastoreEvent, MetastoreMutation, StorageCredentialRecord,
        };
        use crate::metastore::ledger::MetastoreLedger;

        let recorder = PrometheusBuilder::new().build_recorder();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let storage = ScopedStorage::new(
                    Arc::new(MemoryBackend::new()),
                    "metrics-tenant",
                    "metrics-workspace",
                )
                .expect("storage");
                let scope =
                    ControlPlaneScope::workspace_alias("metrics-tenant", "metrics-workspace")
                        .expect("scope");
                let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
                ledger
                    .append_event(&MetastoreEvent::new_scoped(
                        &scope,
                        "event_001",
                        1,
                        MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                            credential_id: "cred_01".to_string(),
                            name: "cred".to_string(),
                            cloud: "gcs".to_string(),
                            owner: "owner".to_string(),
                            lifecycle_state: LifecycleState::Active,
                            updated_at_ms: 1,
                            properties: std::collections::BTreeMap::new(),
                            secret_material_ref: None,
                            encrypted_payload: None,
                        }),
                    ))
                    .await
                    .expect("append");
                storage
                    .put_raw(
                        "ledger/metastore-sequences/00000000000000000002.event_id",
                        Bytes::from_static(b"event_002"),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
                    .expect("reservation");
                storage
                    .put_raw(
                        "ledger/metastore-latest/pending.json",
                        Bytes::from_static(br#"{"event_id":"event_002","sequence":2}"#),
                        WritePrecondition::None,
                    )
                    .await
                    .expect("pending marker");

                assert!(ledger.latest_watermark().await.is_err());
                let settled = ledger
                    .with_abandon_after(std::time::Duration::ZERO)
                    .latest_watermark()
                    .await
                    .expect("settled head");
                assert_eq!(settled.map(|watermark| watermark.sequence), Some(2));
            });
        });

        let rendered = recorder.handle().render();
        assert_eq!(
            Some(1.0),
            sample(
                &rendered,
                "arco_metastore_ledger_rejections_total{operation=\"latest_watermark\",reason=\"in_flight\"}"
            ),
            "{rendered}"
        );
        assert_eq!(
            Some(1.0),
            sample(
                &rendered,
                "arco_metastore_ledger_repairs_total{action=\"aborted\",trigger=\"reader\"}"
            ),
            "{rendered}"
        );
    }

    /// Registration creates every `latest_watermark` refusal series at zero.
    /// The ledger alert rules take `increase()` over these series, which
    /// cannot see the increment that creates a series, so without the zero a
    /// replica's first refusal would not page. A later registration keeps a
    /// recorded refusal, and append refusals get a series only when recorded.
    #[test]
    fn registration_creates_every_head_read_refusal_series_at_zero() {
        let recorder = PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || {
            super::register_metrics();
            super::record_metastore_ledger_rejection("latest_watermark", "slot_mismatch");
            super::register_metrics();
        });
        let rendered = recorder.handle().render();
        for (reason, count) in [
            ("in_flight", 0.0),
            ("age_unknown", 0.0),
            ("slot_mismatch", 1.0),
            ("settle_span_exceeded", 0.0),
            ("reservation_unresolved", 0.0),
            ("storage_error", 0.0),
            ("settle_race", 0.0),
            ("integrity_error", 0.0),
        ] {
            let series = format!(
                "arco_metastore_ledger_rejections_total{{operation=\"latest_watermark\",reason=\"{reason}\"}}"
            );
            assert_eq!(Some(count), sample(&rendered, &series), "{rendered}");
        }
        assert_eq!(
            8,
            rendered
                .lines()
                .filter(|line| line.starts_with("arco_metastore_ledger_rejections_total{"))
                .count(),
            "{rendered}"
        );
    }

    /// The maintenance, purge and trim emitters label their series and never
    /// create a series for a zero increment.
    #[test]
    fn maintenance_and_trim_emitters_label_series_and_skip_zero_increments() {
        let recorder = PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || {
            super::record_maintenance_published("catalog", MaintenanceKind::Consolidation);
            super::record_retention_purged_rows(
                "catalog",
                PurgedCounts {
                    expired_rows: 0,
                    tombstones: 3,
                },
            );
            super::record_outbox_trimmed("catalog", "idle", 0);
            super::record_outbox_trimmed("catalog", "parquet", 4);
        });
        let rendered = recorder.handle().render();
        assert_eq!(
            Some(1.0),
            sample(
                &rendered,
                "arco_state_store_maintenance_published_total{domain=\"catalog\",kind=\"consolidation\"}"
            ),
            "{rendered}"
        );
        assert_eq!(
            Some(3.0),
            sample(
                &rendered,
                "arco_state_store_retention_purged_rows_total{domain=\"catalog\",reason=\"tombstone\"}"
            ),
            "{rendered}"
        );
        assert!(
            !rendered.contains("reason=\"expired\""),
            "a zero purge count records no series: {rendered}"
        );
        assert_eq!(
            Some(4.0),
            sample(
                &rendered,
                "arco_control_store_outbox_trimmed_records_total{domain=\"catalog\",consumer=\"parquet\"}"
            ),
            "{rendered}"
        );
        assert!(
            !rendered.contains("consumer=\"idle\""),
            "a zero trim records no series: {rendered}"
        );
    }
}
