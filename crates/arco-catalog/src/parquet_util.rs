//! Parquet encoding/decoding helpers for Tier-1 catalog snapshots.
//!
//! This module defines the canonical Parquet schemas for Tier-1 snapshot files:
//! - `catalogs.parquet`
//! - `namespaces.parquet`
//! - `tables.parquet`
//! - `columns.parquet`
//! - `commits.parquet`
//! - `lineage_edges.parquet`
//!
//! It also defines the one-row-per-file schema of the `system.catalog.audit`
//! projection, of which the catalog projection materializer writes one file
//! per catalog mutation it materializes (see [`write_audit_records`]).
//!
//! The schemas here are the contract for Parquet readers and API clients.
//! Keep changes backwards-compatible and gated by snapshot versioning.

use std::io::Cursor;
use std::sync::Arc;

use arrow::array::{
    Array as _, BooleanArray, Float32Array, Int32Array, Int64Array, StringArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use parquet::format::KeyValue;
use serde::{Deserialize, Serialize};

use chrono::{DateTime, Utc};

use arco_core::EventId;
use arco_core::control_plane_transactions::{ControlPlaneHandleStatus, ControlPlaneTxPaths};

use crate::error::{CatalogError, Result};
use crate::workspace_snapshot::{RetentionStatus, RetentionTarget};

/// Record stored in `namespaces.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceRecord {
    /// Namespace ID (UUID v7).
    pub id: String,
    /// Parent catalog ID (UUID v7). Null implies legacy/default catalog.
    pub catalog_id: Option<String>,
    /// Namespace name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Creation timestamp (ms since epoch).
    pub created_at: i64,
    /// Update timestamp (ms since epoch).
    pub updated_at: i64,
    /// Optional JSON-encoded UC properties map.
    pub properties_json: Option<String>,
    /// Optional UC storage root.
    pub storage_root: Option<String>,
    /// The owning principal (ADR-045 section 4.1). Written only after the
    /// scope's format-capability marker; `None` for unowned objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_principal_id: Option<String>,
}

/// Record stored in `catalogs.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRecord {
    /// Catalog ID (UUID v7).
    pub id: String,
    /// Catalog name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Creation timestamp (ms since epoch).
    pub created_at: i64,
    /// Update timestamp (ms since epoch).
    pub updated_at: i64,
    /// Optional JSON-encoded UC properties map.
    pub properties_json: Option<String>,
    /// Optional UC storage root.
    pub storage_root: Option<String>,
    /// The owning principal (ADR-045 section 4.1). Written only after the
    /// scope's format-capability marker; `None` for unowned objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_principal_id: Option<String>,
}

/// Record stored in `tables.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRecord {
    /// Table ID (UUID v7).
    pub id: String,
    /// Namespace ID (UUID v7).
    pub namespace_id: String,
    /// Table name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Optional storage location (URI).
    pub location: Option<String>,
    /// Optional file format (e.g., "parquet", "iceberg").
    pub format: Option<String>,
    /// Creation timestamp (ms since epoch).
    pub created_at: i64,
    /// Update timestamp (ms since epoch).
    pub updated_at: i64,
    /// Optional UC table type (e.g. `EXTERNAL`).
    pub table_type: Option<String>,
    /// Optional JSON-encoded UC properties map.
    pub properties_json: Option<String>,
    /// The owning principal (ADR-045 section 4.1). Written only after the
    /// scope's format-capability marker; `None` for unowned objects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_principal_id: Option<String>,
}

/// Record stored in `columns.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnRecord {
    /// Column ID (UUID v7).
    pub id: String,
    /// Parent table ID.
    pub table_id: String,
    /// Column name.
    pub name: String,
    /// Data type (stringified).
    pub data_type: String,
    /// Whether column is nullable.
    pub is_nullable: bool,
    /// Ordinal position (0-indexed).
    pub ordinal: i32,
    /// Optional description.
    pub description: Option<String>,
}

/// Record stored in `lineage_edges.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineageEdgeRecord {
    /// Edge ID. Mixed identity: rows written by the L0 route carry a
    /// content-derived SHA-256 hex digest; rows written before it carry the
    /// per-request ULID that route used to mint. Readers must treat this as
    /// an opaque string and never parse a timestamp out of it.
    pub id: String,
    /// Source entity ID.
    pub source_id: String,
    /// Target entity ID.
    pub target_id: String,
    /// Edge type.
    pub edge_type: String,
    /// Optional run ID.
    pub run_id: Option<String>,
    /// Creation timestamp (ms since epoch).
    pub created_at: i64,
}

/// Record stored in `token_postings.parquet`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchPostingRecord {
    /// Token as indexed.
    pub token: String,
    /// Normalized token (lowercase).
    pub token_norm: String,
    /// Document type (namespace/table/column).
    pub doc_type: String,
    /// Document identifier.
    pub doc_id: String,
    /// Field the token came from (name/description).
    pub field: String,
    /// Relevance score for ranking.
    pub score: f32,
}

/// Record stored in `commits.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogCommitRecord {
    /// Visible commit ULID.
    pub commit_ulid: String,
    /// Immutable manifest selected for this commit when recorded by a witness-aware writer.
    #[serde(default)]
    pub manifest_id: Option<String>,
    /// Canonical private per-event publication witnesses for this commit.
    #[serde(default)]
    pub event_witnesses_json: Option<String>,
    /// Pointer-selected snapshot version.
    pub snapshot_version: i64,
    /// Publication timestamp in milliseconds since epoch.
    pub published_at: i64,
    /// Fencing token held while publishing.
    pub fencing_token: i64,
    /// Watermark event identifier when present.
    pub watermark_event_id: Option<String>,
    /// Catalog DDL operation kind when derivable from the input event.
    pub operation: Option<String>,
    /// Logical object type affected by the commit.
    pub object_type: Option<String>,
    /// Object identifier affected by the commit.
    pub object_id: Option<String>,
    /// Object name affected by the commit.
    pub object_name: Option<String>,
}

/// One catalog audit record as stored in the `system.catalog.audit`
/// projection: the audit record a `control/v1` catalog mutation carries in its
/// projection intent, flattened to one row.
///
/// A catalog restore has no such record; the projection derives its row from
/// the restore notice (family `restore_domain`, actor `restore`; see the field
/// docs).
///
/// Every row materialized today comes from a production (authority format 9)
/// record and carries `authority_manifest_id`; `logical_commit_id` is
/// reserved for a future materializer of the test-only bounded format 8's
/// intents and is always null today. The downstream identity of a row is
/// `(operation_id, logical_sequence)`: keyed operation ids are deterministic,
/// so the same id recurs once its idempotency receipt has been purged and the
/// request re-executes at a later logical sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAuditRow {
    /// Version of the source audit record; always `1`, the production record,
    /// today.
    pub record_version: u32,
    /// Operation identifier; also the projection intent identifier. For a
    /// restore, the restore notice's outbox record id
    /// (`restore:{restore_id}:{attempt}:{domain}`).
    pub operation_id: String,
    /// Operation family, for example `create_catalog`; `restore_domain` for a
    /// restore.
    pub operation_family: String,
    /// Canonical digest of the request; for a restore, the SHA-256 hex of the
    /// restore notice payload bytes.
    pub request_digest: String,
    /// Actor that issued the mutation; `restore` for a restore.
    pub actor: String,
    /// When the adapter accepted the mutation, in milliseconds since the Unix
    /// epoch (UTC); for a restore, the `committed_at_ms` stamp of the
    /// restore's result manifest.
    pub occurred_at_ms: i64,
    /// Committed logical sequence of the mutation (of a restore, its result
    /// sequence). Stored as `Int64`, so values above `i64::MAX` are rejected
    /// on write.
    pub logical_sequence: u64,
    /// Authority manifest that committed the mutation or restore; set on
    /// every row materialized today.
    pub authority_manifest_id: Option<String>,
    /// Physical-layout-independent logical commit identity of a bounded
    /// format 8 mutation. Reserved for a future materializer of those intents;
    /// always null today.
    pub logical_commit_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CatalogCommitEventWitness {
    pub event_id: String,
    pub event_sha256: String,
}

pub(crate) fn encode_catalog_commit_event_witnesses(
    mut witnesses: Vec<CatalogCommitEventWitness>,
) -> Result<String> {
    if witnesses.is_empty() {
        return Err(CatalogError::InvariantViolation {
            message: "catalog commit event witness set is empty".to_string(),
        });
    }
    for witness in &witnesses {
        let event_id =
            witness
                .event_id
                .parse::<EventId>()
                .map_err(|_| CatalogError::InvariantViolation {
                    message: "catalog commit event witness has an invalid event ID".to_string(),
                })?;
        if event_id.to_string() != witness.event_id {
            return Err(CatalogError::InvariantViolation {
                message: "catalog commit event witness has a non-canonical event ID".to_string(),
            });
        }
        let Some(digest) = witness.event_sha256.strip_prefix("sha256:") else {
            return Err(CatalogError::InvariantViolation {
                message: "catalog commit event witness has an invalid event digest".to_string(),
            });
        };
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(CatalogError::InvariantViolation {
                message: "catalog commit event witness has an invalid event digest".to_string(),
            });
        }
    }
    witnesses.sort_unstable_by(|left, right| left.event_id.cmp(&right.event_id));
    if witnesses
        .windows(2)
        .any(|pair| matches!(pair, [left, right] if left.event_id == right.event_id))
    {
        return Err(CatalogError::InvariantViolation {
            message: "catalog commit event witnesses contain a duplicate event ID".to_string(),
        });
    }
    serde_json::to_string(&witnesses).map_err(|error| CatalogError::Serialization {
        message: format!("failed to encode catalog commit event witnesses: {error}"),
    })
}

pub(crate) fn decode_catalog_commit_event_witnesses(
    encoded: &str,
) -> Result<Vec<CatalogCommitEventWitness>> {
    let witnesses: Vec<CatalogCommitEventWitness> =
        serde_json::from_str(encoded).map_err(|_| CatalogError::InvariantViolation {
            message: "catalog commit event witnesses are corrupt".to_string(),
        })?;
    let canonical = encode_catalog_commit_event_witnesses(witnesses.clone())?;
    if canonical != encoded {
        return Err(CatalogError::InvariantViolation {
            message: "catalog commit event witnesses are not canonical".to_string(),
        });
    }
    Ok(witnesses)
}

/// Safe row exposed by the manifest-selected `system.catalog.snapshots` projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceSnapshotCatalogRecord {
    snapshot_id: String,
    record_version: u32,
    created_at: i64,
    retained_until: i64,
    retention_status: RetentionStatus,
    domain_count: u32,
    parent_snapshot_id: Option<String>,
    has_legacy_compatibility: bool,
}

impl WorkspaceSnapshotCatalogRecord {
    /// Creates one exact-safe snapshot catalog row.
    ///
    /// # Errors
    ///
    /// Returns a validation error for malformed IDs, versions, times, or counts.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        snapshot_id: impl Into<String>,
        record_version: u32,
        created_at: DateTime<Utc>,
        retained_until: DateTime<Utc>,
        retention_status: RetentionStatus,
        domain_count: usize,
        parent_snapshot_id: Option<String>,
        has_legacy_compatibility: bool,
    ) -> Result<Self> {
        let snapshot_id = snapshot_id.into();
        RetentionTarget::snapshot(snapshot_id.clone())?;
        if record_version != 1 {
            return Err(CatalogError::Validation {
                message: "snapshot catalog record_version must be 1".to_string(),
            });
        }
        if retained_until <= created_at {
            return Err(CatalogError::Validation {
                message: "snapshot catalog retained_until must follow created_at".to_string(),
            });
        }
        if let Some(parent) = &parent_snapshot_id {
            RetentionTarget::snapshot(parent.clone())?;
        }
        let domain_count = u32::try_from(domain_count).map_err(|_| CatalogError::Validation {
            message: "snapshot catalog domain_count exceeds u32".to_string(),
        })?;
        Ok(Self {
            snapshot_id,
            record_version,
            created_at: created_at.timestamp_millis(),
            retained_until: retained_until.timestamp_millis(),
            retention_status,
            domain_count,
            parent_snapshot_id,
            has_legacy_compatibility,
        })
    }
}

/// Safe row exposed by the manifest-selected `system.catalog.transactions` projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionHandleCatalogRecord {
    handle_id: String,
    record_version: u32,
    lifecycle: ControlPlaneHandleStatus,
    created_at: i64,
    updated_at: i64,
    expires_at: i64,
    prepared_at: Option<i64>,
    committing_at: Option<i64>,
    visible_at: Option<i64>,
    terminal_at: Option<i64>,
    mutation_count: u32,
    visible_mutation_count: u32,
}

impl TransactionHandleCatalogRecord {
    /// Creates one exact-safe transaction-handle catalog row.
    ///
    /// # Errors
    ///
    /// Returns a validation error for malformed IDs, versions, lifecycle
    /// evidence, timestamps, or counts.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        handle_id: impl Into<String>,
        record_version: u32,
        lifecycle: ControlPlaneHandleStatus,
        created_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        prepared_at: Option<DateTime<Utc>>,
        committing_at: Option<DateTime<Utc>>,
        visible_at: Option<DateTime<Utc>>,
        terminal_at: Option<DateTime<Utc>>,
        mutation_count: usize,
        visible_mutation_count: usize,
    ) -> Result<Self> {
        let handle_id = handle_id.into();
        validate_transaction_handle_id(&handle_id)?;
        if record_version != 1 {
            return Err(transaction_catalog_validation(
                "transaction handle catalog record_version must be 1",
            ));
        }
        validate_transaction_timestamp_order(
            lifecycle,
            created_at,
            updated_at,
            expires_at,
            prepared_at.as_ref(),
            committing_at.as_ref(),
            visible_at.as_ref(),
            terminal_at.as_ref(),
        )?;

        let mutation_count = u32::try_from(mutation_count).map_err(|_| {
            transaction_catalog_validation("transaction handle catalog mutation_count exceeds u32")
        })?;
        let visible_mutation_count = u32::try_from(visible_mutation_count).map_err(|_| {
            transaction_catalog_validation(
                "transaction handle catalog visible_mutation_count exceeds u32",
            )
        })?;
        if visible_mutation_count > mutation_count {
            return Err(transaction_catalog_validation(
                "transaction handle catalog visible_mutation_count exceeds mutation_count",
            ));
        }

        validate_transaction_lifecycle_evidence(
            lifecycle,
            expires_at,
            prepared_at.as_ref(),
            committing_at.as_ref(),
            visible_at.as_ref(),
            terminal_at.as_ref(),
            mutation_count,
            visible_mutation_count,
        )?;

        Ok(Self {
            handle_id,
            record_version,
            lifecycle,
            created_at: created_at.timestamp_millis(),
            updated_at: updated_at.timestamp_millis(),
            expires_at: expires_at.timestamp_millis(),
            prepared_at: prepared_at.map(|timestamp| timestamp.timestamp_millis()),
            committing_at: committing_at.map(|timestamp| timestamp.timestamp_millis()),
            visible_at: visible_at.map(|timestamp| timestamp.timestamp_millis()),
            terminal_at: terminal_at.map(|timestamp| timestamp.timestamp_millis()),
            mutation_count,
            visible_mutation_count,
        })
    }
}

fn transaction_catalog_validation(message: impl Into<String>) -> CatalogError {
    CatalogError::Validation {
        message: message.into(),
    }
}

fn validate_transaction_handle_id(handle_id: &str) -> Result<()> {
    ControlPlaneTxPaths::handle_record(handle_id)
        .map(|_| ())
        .map_err(|error| {
            transaction_catalog_validation(format!(
                "transaction handle catalog handle_id is invalid: {error}"
            ))
        })
}

#[allow(clippy::too_many_arguments)]
fn validate_transaction_timestamp_order(
    lifecycle: ControlPlaneHandleStatus,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    prepared_at: Option<&DateTime<Utc>>,
    committing_at: Option<&DateTime<Utc>>,
    visible_at: Option<&DateTime<Utc>>,
    terminal_at: Option<&DateTime<Utc>>,
) -> Result<()> {
    if updated_at < created_at {
        return Err(transaction_catalog_validation(
            "transaction handle catalog updated_at must not precede created_at",
        ));
    }
    if expires_at <= created_at {
        return Err(transaction_catalog_validation(
            "transaction handle catalog expires_at must follow created_at",
        ));
    }
    for (field, timestamp) in [
        ("prepared_at", prepared_at),
        ("committing_at", committing_at),
        ("visible_at", visible_at),
        ("terminal_at", terminal_at),
    ] {
        if timestamp.is_some_and(|timestamp| timestamp < &created_at || timestamp > &updated_at) {
            return Err(transaction_catalog_validation(format!(
                "transaction handle catalog {field} must be between created_at and updated_at"
            )));
        }
    }
    if prepared_at
        .zip(committing_at)
        .is_some_and(|(prepared, committing)| committing < prepared)
    {
        return Err(transaction_catalog_validation(
            "transaction handle catalog committing_at must not precede prepared_at",
        ));
    }
    if committing_at
        .zip(visible_at)
        .is_some_and(|(committing, visible)| visible < committing)
    {
        return Err(transaction_catalog_validation(
            "transaction handle catalog visible_at must not precede committing_at",
        ));
    }
    if prepared_at.is_some_and(|prepared| prepared >= &expires_at) {
        return Err(transaction_catalog_validation(
            "transaction handle catalog prepared_at must precede expires_at",
        ));
    }
    if committing_at.is_some_and(|committing| committing >= &expires_at) {
        return Err(transaction_catalog_validation(
            "transaction handle catalog committing_at must precede expires_at",
        ));
    }
    if terminal_at
        .zip(prepared_at)
        .is_some_and(|(terminal, prepared)| terminal < prepared)
    {
        return Err(transaction_catalog_validation(
            "transaction handle catalog terminal_at must not precede prepared_at",
        ));
    }
    if lifecycle == ControlPlaneHandleStatus::Aborted
        && terminal_at.is_some_and(|terminal| terminal >= &expires_at)
    {
        return Err(transaction_catalog_validation(
            "transaction handle catalog ABORTED terminal_at must precede expires_at",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_transaction_lifecycle_evidence(
    lifecycle: ControlPlaneHandleStatus,
    expires_at: DateTime<Utc>,
    prepared_at: Option<&DateTime<Utc>>,
    committing_at: Option<&DateTime<Utc>>,
    visible_at: Option<&DateTime<Utc>>,
    terminal_at: Option<&DateTime<Utc>>,
    mutation_count: u32,
    visible_mutation_count: u32,
) -> Result<()> {
    let no_forward_timestamps = committing_at.is_none() && visible_at.is_none();
    let no_visible_mutations = visible_mutation_count == 0;
    let has_mutations = mutation_count > 0;
    let valid = match lifecycle {
        ControlPlaneHandleStatus::Open => {
            prepared_at.is_none()
                && no_forward_timestamps
                && terminal_at.is_none()
                && no_visible_mutations
        }
        ControlPlaneHandleStatus::Preparing => {
            has_mutations
                && prepared_at.is_none()
                && no_forward_timestamps
                && terminal_at.is_none()
                && no_visible_mutations
        }
        ControlPlaneHandleStatus::Prepared => {
            has_mutations
                && prepared_at.is_some()
                && no_forward_timestamps
                && terminal_at.is_none()
                && no_visible_mutations
        }
        ControlPlaneHandleStatus::Committing | ControlPlaneHandleStatus::RepairRequired => {
            has_mutations
                && prepared_at.is_some()
                && committing_at.is_some()
                && visible_at.is_none()
                && terminal_at.is_none()
        }
        ControlPlaneHandleStatus::Visible => {
            has_mutations
                && prepared_at.is_some()
                && committing_at.is_some()
                && visible_at.is_some()
                && terminal_at.is_none()
                && visible_mutation_count == mutation_count
        }
        ControlPlaneHandleStatus::Aborted => {
            no_forward_timestamps && terminal_at.is_some() && no_visible_mutations
        }
        ControlPlaneHandleStatus::Expired => {
            no_forward_timestamps
                && terminal_at.is_some_and(|terminal| terminal >= &expires_at)
                && no_visible_mutations
        }
    };
    if !valid {
        return Err(transaction_catalog_validation(format!(
            "transaction handle catalog lifecycle evidence is inconsistent for {lifecycle:?}"
        )));
    }
    Ok(())
}

fn namespaces_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("catalog_id", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, true),
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
        Field::new("properties_json", DataType::Utf8, true),
        Field::new("storage_root", DataType::Utf8, true),
    ]))
}

fn catalogs_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, true),
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
        Field::new("properties_json", DataType::Utf8, true),
        Field::new("storage_root", DataType::Utf8, true),
    ]))
}

fn tables_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("namespace_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, true),
        Field::new("location", DataType::Utf8, true),
        Field::new("format", DataType::Utf8, true),
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
        Field::new("table_type", DataType::Utf8, true),
        Field::new("properties_json", DataType::Utf8, true),
    ]))
}

fn columns_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("table_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("data_type", DataType::Utf8, false),
        Field::new("is_nullable", DataType::Boolean, false),
        Field::new("ordinal", DataType::Int32, false),
        Field::new("description", DataType::Utf8, true),
    ]))
}

fn lineage_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("source_id", DataType::Utf8, false),
        Field::new("target_id", DataType::Utf8, false),
        Field::new("edge_type", DataType::Utf8, false),
        Field::new("run_id", DataType::Utf8, true),
        Field::new("created_at", DataType::Int64, false),
    ]))
}

fn search_postings_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("token", DataType::Utf8, false),
        Field::new("token_norm", DataType::Utf8, false),
        Field::new("doc_type", DataType::Utf8, false),
        Field::new("doc_id", DataType::Utf8, false),
        Field::new("field", DataType::Utf8, false),
        Field::new("score", DataType::Float32, false),
    ]))
}

fn commits_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("commit_ulid", DataType::Utf8, false),
        Field::new("snapshot_version", DataType::Int64, false),
        Field::new("published_at", DataType::Int64, false),
        Field::new("fencing_token", DataType::Int64, false),
        Field::new("watermark_event_id", DataType::Utf8, true),
        Field::new("operation", DataType::Utf8, true),
        Field::new("object_type", DataType::Utf8, true),
        Field::new("object_id", DataType::Utf8, true),
        Field::new("object_name", DataType::Utf8, true),
        Field::new("manifest_id", DataType::Utf8, true),
        Field::new("event_witnesses_json", DataType::Utf8, true),
    ]))
}

fn workspace_snapshots_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("snapshot_id", DataType::Utf8, false),
        Field::new("record_version", DataType::UInt32, false),
        Field::new("created_at", DataType::Int64, false),
        Field::new("retained_until", DataType::Int64, false),
        Field::new("retention_status", DataType::Utf8, false),
        Field::new("domain_count", DataType::UInt32, false),
        Field::new("parent_snapshot_id", DataType::Utf8, true),
        Field::new("has_legacy_compatibility", DataType::Boolean, false),
    ]))
}

fn transaction_handles_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("handle_id", DataType::Utf8, false),
        Field::new("record_version", DataType::UInt32, false),
        Field::new("lifecycle", DataType::Utf8, false),
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
        Field::new("expires_at", DataType::Int64, false),
        Field::new("prepared_at", DataType::Int64, true),
        Field::new("committing_at", DataType::Int64, true),
        Field::new("visible_at", DataType::Int64, true),
        Field::new("terminal_at", DataType::Int64, true),
        Field::new("mutation_count", DataType::UInt32, false),
        Field::new("visible_mutation_count", DataType::UInt32, false),
    ]))
}

fn audit_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("record_version", DataType::UInt32, false),
        Field::new("operation_id", DataType::Utf8, false),
        Field::new("operation_family", DataType::Utf8, false),
        Field::new("request_digest", DataType::Utf8, false),
        Field::new("actor", DataType::Utf8, false),
        Field::new("occurred_at_ms", DataType::Int64, false),
        Field::new("logical_sequence", DataType::Int64, false),
        Field::new("authority_manifest_id", DataType::Utf8, true),
        Field::new("logical_commit_id", DataType::Utf8, true),
    ]))
}

// ============================================================================
// Public Schema Accessors (for tests and external consumers)
// ============================================================================

/// Nullable owner column of `catalogs.parquet`, `namespaces.parquet` and
/// `tables.parquet` (ADR-045 section 4.1, additive per ADR-006).
///
/// A snapshot carries the column only when at least one of its rows is owned,
/// which can only happen after the scope's format-capability marker. Before
/// the marker every snapshot keeps exactly the old columns. Readers accept
/// both shapes; older readers select columns by name and ignore it.
pub const OWNER_PRINCIPAL_COLUMN: &str = "owner_principal_id";

fn with_owner_column(schema: &Arc<Schema>) -> Arc<Schema> {
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(OWNER_PRINCIPAL_COLUMN, DataType::Utf8, true));
    Arc::new(Schema::new(fields))
}

/// The schema and owner column of one snapshot: the old schema when no row is
/// owned, otherwise the old schema plus the nullable owner column.
fn owned_schema_and_column<'a>(
    base: Arc<Schema>,
    owners: impl Iterator<Item = Option<&'a str>>,
) -> (Arc<Schema>, Option<arrow::array::ArrayRef>) {
    let owners: Vec<Option<&str>> = owners.collect();
    if owners.iter().all(Option::is_none) {
        return (base, None);
    }
    (
        with_owner_column(&base),
        Some(Arc::new(StringArray::from(owners))),
    )
}

/// Returns the namespace schema for golden file comparison: every column a
/// snapshot may carry, including the nullable owner column.
#[must_use]
pub fn namespace_schema() -> Schema {
    (*with_owner_column(&namespaces_schema())).clone()
}

/// Returns the catalog schema for golden file comparison: every column a
/// snapshot may carry, including the nullable owner column.
#[must_use]
pub fn catalog_schema() -> Schema {
    (*with_owner_column(&catalogs_schema())).clone()
}

/// Returns the table schema for golden file comparison: every column a
/// snapshot may carry, including the nullable owner column.
#[must_use]
pub fn table_schema() -> Schema {
    (*with_owner_column(&tables_schema())).clone()
}

/// Returns the column schema for golden file comparison.
#[must_use]
pub fn column_schema() -> Schema {
    (*columns_schema()).clone()
}

/// Returns the lineage edge schema for golden file comparison.
#[must_use]
pub fn lineage_edge_schema() -> Schema {
    (*lineage_schema()).clone()
}

/// Returns the search posting schema for golden file comparison.
#[must_use]
pub fn search_posting_schema() -> Schema {
    (*search_postings_schema()).clone()
}

/// Returns the catalog commit schema for golden file comparison.
#[must_use]
pub fn commit_schema() -> Schema {
    (*commits_schema()).clone()
}

/// Returns the exact safe schema for `system.catalog.snapshots`.
#[must_use]
pub fn workspace_snapshot_schema() -> Schema {
    (*workspace_snapshots_schema()).clone()
}

/// Returns the exact safe schema for `system.catalog.transactions`.
#[must_use]
pub fn transaction_handle_schema() -> Schema {
    (*transaction_handles_schema()).clone()
}

/// Returns the exact schema of `system.catalog.audit` projection files.
#[must_use]
pub fn catalog_audit_schema() -> Schema {
    (*audit_schema()).clone()
}

fn writer_properties() -> WriterProperties {
    // Keep properties minimal and widely compatible with Parquet readers.
    let created_by = KeyValue {
        key: "created_by".to_string(),
        value: Some("arco-catalog".to_string()),
    };
    WriterProperties::builder()
        .set_key_value_metadata(Some(vec![created_by]))
        .build()
}

fn write_single_batch(schema: Arc<Schema>, batch: &RecordBatch) -> Result<Bytes> {
    let mut cursor = Cursor::new(Vec::<u8>::new());
    let props = writer_properties();
    let mut writer = ArrowWriter::try_new(&mut cursor, schema, Some(props)).map_err(|e| {
        CatalogError::Parquet {
            message: format!("parquet writer init failed: {e}"),
        }
    })?;
    writer.write(batch).map_err(|e| CatalogError::Parquet {
        message: format!("parquet write failed: {e}"),
    })?;
    writer.close().map_err(|e| CatalogError::Parquet {
        message: format!("parquet close failed: {e}"),
    })?;
    Ok(Bytes::from(cursor.into_inner()))
}

/// Writes `namespaces.parquet`.
///
/// # Errors
///
/// Returns an error if the record batch cannot be built or the Parquet write
/// fails.
pub fn write_namespaces(rows: &[NamespaceRecord]) -> Result<Bytes> {
    let (schema, owners) = owned_schema_and_column(
        namespaces_schema(),
        rows.iter().map(|r| r.owner_principal_id.as_deref()),
    );

    let ids = StringArray::from(rows.iter().map(|r| Some(r.id.as_str())).collect::<Vec<_>>());
    let catalog_ids = StringArray::from(
        rows.iter()
            .map(|r| r.catalog_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let names = StringArray::from(
        rows.iter()
            .map(|r| Some(r.name.as_str()))
            .collect::<Vec<_>>(),
    );
    let descriptions = StringArray::from(
        rows.iter()
            .map(|r| r.description.as_deref())
            .collect::<Vec<_>>(),
    );
    let created_at = Int64Array::from(rows.iter().map(|r| r.created_at).collect::<Vec<_>>());
    let updated_at = Int64Array::from(rows.iter().map(|r| r.updated_at).collect::<Vec<_>>());
    let properties_json = StringArray::from(
        rows.iter()
            .map(|r| r.properties_json.as_deref())
            .collect::<Vec<_>>(),
    );
    let storage_roots = StringArray::from(
        rows.iter()
            .map(|r| r.storage_root.as_deref())
            .collect::<Vec<_>>(),
    );

    let mut columns: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(catalog_ids),
        Arc::new(names),
        Arc::new(descriptions),
        Arc::new(created_at),
        Arc::new(updated_at),
        Arc::new(properties_json),
        Arc::new(storage_roots),
    ];
    columns.extend(owners);
    let batch =
        RecordBatch::try_new(schema.clone(), columns).map_err(|e| CatalogError::Parquet {
            message: format!("record batch build failed: {e}"),
        })?;

    write_single_batch(schema, &batch)
}

/// Writes `catalogs.parquet`.
///
/// # Errors
///
/// Returns an error if the record batch cannot be built or the Parquet write
/// fails.
pub fn write_catalogs(rows: &[CatalogRecord]) -> Result<Bytes> {
    let (schema, owners) = owned_schema_and_column(
        catalogs_schema(),
        rows.iter().map(|r| r.owner_principal_id.as_deref()),
    );

    let ids = StringArray::from(rows.iter().map(|r| Some(r.id.as_str())).collect::<Vec<_>>());
    let names = StringArray::from(
        rows.iter()
            .map(|r| Some(r.name.as_str()))
            .collect::<Vec<_>>(),
    );
    let descriptions = StringArray::from(
        rows.iter()
            .map(|r| r.description.as_deref())
            .collect::<Vec<_>>(),
    );
    let created_at = Int64Array::from(rows.iter().map(|r| r.created_at).collect::<Vec<_>>());
    let updated_at = Int64Array::from(rows.iter().map(|r| r.updated_at).collect::<Vec<_>>());
    let properties_json = StringArray::from(
        rows.iter()
            .map(|r| r.properties_json.as_deref())
            .collect::<Vec<_>>(),
    );
    let storage_roots = StringArray::from(
        rows.iter()
            .map(|r| r.storage_root.as_deref())
            .collect::<Vec<_>>(),
    );

    let mut columns: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(names),
        Arc::new(descriptions),
        Arc::new(created_at),
        Arc::new(updated_at),
        Arc::new(properties_json),
        Arc::new(storage_roots),
    ];
    columns.extend(owners);
    let batch =
        RecordBatch::try_new(schema.clone(), columns).map_err(|e| CatalogError::Parquet {
            message: format!("record batch build failed: {e}"),
        })?;

    write_single_batch(schema, &batch)
}

/// Writes `tables.parquet`.
///
/// # Errors
///
/// Returns an error if the record batch cannot be built or the Parquet write
/// fails.
pub fn write_tables(rows: &[TableRecord]) -> Result<Bytes> {
    let (schema, owners) = owned_schema_and_column(
        tables_schema(),
        rows.iter().map(|r| r.owner_principal_id.as_deref()),
    );

    let ids = StringArray::from(rows.iter().map(|r| Some(r.id.as_str())).collect::<Vec<_>>());
    let namespace_ids = StringArray::from(
        rows.iter()
            .map(|r| Some(r.namespace_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let names = StringArray::from(
        rows.iter()
            .map(|r| Some(r.name.as_str()))
            .collect::<Vec<_>>(),
    );
    let descriptions = StringArray::from(
        rows.iter()
            .map(|r| r.description.as_deref())
            .collect::<Vec<_>>(),
    );
    let locations = StringArray::from(
        rows.iter()
            .map(|r| r.location.as_deref())
            .collect::<Vec<_>>(),
    );
    let formats = StringArray::from(rows.iter().map(|r| r.format.as_deref()).collect::<Vec<_>>());
    let created_at = Int64Array::from(rows.iter().map(|r| r.created_at).collect::<Vec<_>>());
    let updated_at = Int64Array::from(rows.iter().map(|r| r.updated_at).collect::<Vec<_>>());
    let table_types = StringArray::from(
        rows.iter()
            .map(|r| r.table_type.as_deref())
            .collect::<Vec<_>>(),
    );
    let properties_json = StringArray::from(
        rows.iter()
            .map(|r| r.properties_json.as_deref())
            .collect::<Vec<_>>(),
    );

    let mut columns: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(namespace_ids),
        Arc::new(names),
        Arc::new(descriptions),
        Arc::new(locations),
        Arc::new(formats),
        Arc::new(created_at),
        Arc::new(updated_at),
        Arc::new(table_types),
        Arc::new(properties_json),
    ];
    columns.extend(owners);
    let batch =
        RecordBatch::try_new(schema.clone(), columns).map_err(|e| CatalogError::Parquet {
            message: format!("record batch build failed: {e}"),
        })?;

    write_single_batch(schema, &batch)
}

/// Writes `columns.parquet`.
///
/// # Errors
///
/// Returns an error if the record batch cannot be built or the Parquet write
/// fails.
pub fn write_columns(rows: &[ColumnRecord]) -> Result<Bytes> {
    let schema = columns_schema();

    let ids = StringArray::from(rows.iter().map(|r| Some(r.id.as_str())).collect::<Vec<_>>());
    let table_ids = StringArray::from(
        rows.iter()
            .map(|r| Some(r.table_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let names = StringArray::from(
        rows.iter()
            .map(|r| Some(r.name.as_str()))
            .collect::<Vec<_>>(),
    );
    let data_types = StringArray::from(
        rows.iter()
            .map(|r| Some(r.data_type.as_str()))
            .collect::<Vec<_>>(),
    );
    let is_nullable = BooleanArray::from(rows.iter().map(|r| r.is_nullable).collect::<Vec<_>>());
    let ordinal = Int32Array::from(rows.iter().map(|r| r.ordinal).collect::<Vec<_>>());
    let descriptions = StringArray::from(
        rows.iter()
            .map(|r| r.description.as_deref())
            .collect::<Vec<_>>(),
    );

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(ids),
            Arc::new(table_ids),
            Arc::new(names),
            Arc::new(data_types),
            Arc::new(is_nullable),
            Arc::new(ordinal),
            Arc::new(descriptions),
        ],
    )
    .map_err(|e| CatalogError::Parquet {
        message: format!("record batch build failed: {e}"),
    })?;

    write_single_batch(schema, &batch)
}

/// Writes `lineage_edges.parquet`.
///
/// # Errors
///
/// Returns an error if the record batch cannot be built or the Parquet write
/// fails.
pub fn write_lineage_edges(rows: &[LineageEdgeRecord]) -> Result<Bytes> {
    let schema = lineage_schema();

    let ids = StringArray::from(rows.iter().map(|r| Some(r.id.as_str())).collect::<Vec<_>>());
    let source_ids = StringArray::from(
        rows.iter()
            .map(|r| Some(r.source_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let target_ids = StringArray::from(
        rows.iter()
            .map(|r| Some(r.target_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let edge_types = StringArray::from(
        rows.iter()
            .map(|r| Some(r.edge_type.as_str()))
            .collect::<Vec<_>>(),
    );
    let run_ids = StringArray::from(rows.iter().map(|r| r.run_id.as_deref()).collect::<Vec<_>>());
    let created_at = Int64Array::from(rows.iter().map(|r| r.created_at).collect::<Vec<_>>());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(ids),
            Arc::new(source_ids),
            Arc::new(target_ids),
            Arc::new(edge_types),
            Arc::new(run_ids),
            Arc::new(created_at),
        ],
    )
    .map_err(|e| CatalogError::Parquet {
        message: format!("record batch build failed: {e}"),
    })?;

    write_single_batch(schema, &batch)
}

/// Writes `token_postings.parquet`.
///
/// # Errors
/// Returns an error if record batch construction or parquet serialization fails.
pub fn write_search_postings(rows: &[SearchPostingRecord]) -> Result<Bytes> {
    let schema = search_postings_schema();

    let tokens = StringArray::from(
        rows.iter()
            .map(|r| Some(r.token.as_str()))
            .collect::<Vec<_>>(),
    );
    let token_norms = StringArray::from(
        rows.iter()
            .map(|r| Some(r.token_norm.as_str()))
            .collect::<Vec<_>>(),
    );
    let doc_types = StringArray::from(
        rows.iter()
            .map(|r| Some(r.doc_type.as_str()))
            .collect::<Vec<_>>(),
    );
    let doc_ids = StringArray::from(
        rows.iter()
            .map(|r| Some(r.doc_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let fields = StringArray::from(
        rows.iter()
            .map(|r| Some(r.field.as_str()))
            .collect::<Vec<_>>(),
    );
    let scores = Float32Array::from(rows.iter().map(|r| r.score).collect::<Vec<_>>());

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(tokens),
            Arc::new(token_norms),
            Arc::new(doc_types),
            Arc::new(doc_ids),
            Arc::new(fields),
            Arc::new(scores),
        ],
    )
    .map_err(|e| CatalogError::Parquet {
        message: format!("record batch build failed: {e}"),
    })?;

    write_single_batch(schema, &batch)
}

/// Writes `commits.parquet`.
///
/// # Errors
///
/// Returns an error if the record batch cannot be built or the Parquet write
/// fails.
pub fn write_commits(rows: &[CatalogCommitRecord]) -> Result<Bytes> {
    let schema = commits_schema();

    let commit_ulids = StringArray::from(
        rows.iter()
            .map(|r| Some(r.commit_ulid.as_str()))
            .collect::<Vec<_>>(),
    );
    let manifest_ids = StringArray::from(
        rows.iter()
            .map(|r| r.manifest_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let event_witnesses = StringArray::from(
        rows.iter()
            .map(|r| r.event_witnesses_json.as_deref())
            .collect::<Vec<_>>(),
    );
    let snapshot_versions =
        Int64Array::from(rows.iter().map(|r| r.snapshot_version).collect::<Vec<_>>());
    let published_at = Int64Array::from(rows.iter().map(|r| r.published_at).collect::<Vec<_>>());
    let fencing_tokens = Int64Array::from(rows.iter().map(|r| r.fencing_token).collect::<Vec<_>>());
    let watermark_event_ids = StringArray::from(
        rows.iter()
            .map(|r| r.watermark_event_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let operations = StringArray::from(
        rows.iter()
            .map(|r| r.operation.as_deref())
            .collect::<Vec<_>>(),
    );
    let object_types = StringArray::from(
        rows.iter()
            .map(|r| r.object_type.as_deref())
            .collect::<Vec<_>>(),
    );
    let object_ids = StringArray::from(
        rows.iter()
            .map(|r| r.object_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let object_names = StringArray::from(
        rows.iter()
            .map(|r| r.object_name.as_deref())
            .collect::<Vec<_>>(),
    );

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(commit_ulids),
            Arc::new(snapshot_versions),
            Arc::new(published_at),
            Arc::new(fencing_tokens),
            Arc::new(watermark_event_ids),
            Arc::new(operations),
            Arc::new(object_types),
            Arc::new(object_ids),
            Arc::new(object_names),
            Arc::new(manifest_ids),
            Arc::new(event_witnesses),
        ],
    )
    .map_err(|e| CatalogError::Parquet {
        message: format!("record batch build failed: {e}"),
    })?;

    write_single_batch(schema, &batch)
}

/// Writes the exact-safe `snapshots.parquet` projection.
///
/// # Errors
///
/// Returns an error if the record batch or Parquet file cannot be built.
pub fn write_workspace_snapshots(rows: &[WorkspaceSnapshotCatalogRecord]) -> Result<Bytes> {
    let schema = workspace_snapshots_schema();
    let snapshot_ids = StringArray::from(
        rows.iter()
            .map(|row| Some(row.snapshot_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let record_versions = UInt32Array::from(
        rows.iter()
            .map(|row| row.record_version)
            .collect::<Vec<_>>(),
    );
    let created_at = Int64Array::from(rows.iter().map(|row| row.created_at).collect::<Vec<_>>());
    let retained_until = Int64Array::from(
        rows.iter()
            .map(|row| row.retained_until)
            .collect::<Vec<_>>(),
    );
    let retention_status = StringArray::from(
        rows.iter()
            .map(|row| {
                Some(match row.retention_status {
                    RetentionStatus::Active => "active",
                    RetentionStatus::Expired => "expired",
                    RetentionStatus::Released => "released",
                })
            })
            .collect::<Vec<_>>(),
    );
    let domain_count =
        UInt32Array::from(rows.iter().map(|row| row.domain_count).collect::<Vec<_>>());
    let parent_snapshot_ids = StringArray::from(
        rows.iter()
            .map(|row| row.parent_snapshot_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let has_legacy_compatibility = BooleanArray::from(
        rows.iter()
            .map(|row| row.has_legacy_compatibility)
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(snapshot_ids),
            Arc::new(record_versions),
            Arc::new(created_at),
            Arc::new(retained_until),
            Arc::new(retention_status),
            Arc::new(domain_count),
            Arc::new(parent_snapshot_ids),
            Arc::new(has_legacy_compatibility),
        ],
    )
    .map_err(|error| CatalogError::Parquet {
        message: format!("snapshot catalog record batch build failed: {error}"),
    })?;
    write_single_batch(schema, &batch)
}

/// Writes the exact-safe `transactions.parquet` projection.
///
/// Rows are sorted by canonical handle ID so an equivalent row set produces
/// identical Parquet bytes regardless of caller order.
///
/// # Errors
///
/// Returns an error for duplicate handle IDs or if the record batch or
/// Parquet file cannot be built.
pub fn write_transaction_handles(rows: &[TransactionHandleCatalogRecord]) -> Result<Bytes> {
    let schema = transaction_handles_schema();
    let mut rows = rows.iter().collect::<Vec<_>>();
    rows.sort_unstable_by(|left, right| left.handle_id.cmp(&right.handle_id));
    if rows
        .windows(2)
        .any(|pair| matches!(pair, [left, right] if left.handle_id == right.handle_id))
    {
        return Err(transaction_catalog_validation(
            "transaction handle catalog projection contains duplicate handle_id rows",
        ));
    }

    let handle_ids = StringArray::from(
        rows.iter()
            .map(|row| Some(row.handle_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let record_versions = UInt32Array::from(
        rows.iter()
            .map(|row| row.record_version)
            .collect::<Vec<_>>(),
    );
    let lifecycles = StringArray::from(
        rows.iter()
            .map(|row| Some(transaction_handle_lifecycle_name(row.lifecycle)))
            .collect::<Vec<_>>(),
    );
    let created_at = Int64Array::from(rows.iter().map(|row| row.created_at).collect::<Vec<_>>());
    let updated_at = Int64Array::from(rows.iter().map(|row| row.updated_at).collect::<Vec<_>>());
    let expires_at = Int64Array::from(rows.iter().map(|row| row.expires_at).collect::<Vec<_>>());
    let prepared_at = Int64Array::from(rows.iter().map(|row| row.prepared_at).collect::<Vec<_>>());
    let committing_at =
        Int64Array::from(rows.iter().map(|row| row.committing_at).collect::<Vec<_>>());
    let visible_at = Int64Array::from(rows.iter().map(|row| row.visible_at).collect::<Vec<_>>());
    let terminal_at = Int64Array::from(rows.iter().map(|row| row.terminal_at).collect::<Vec<_>>());
    let mutation_count = UInt32Array::from(
        rows.iter()
            .map(|row| row.mutation_count)
            .collect::<Vec<_>>(),
    );
    let visible_mutation_count = UInt32Array::from(
        rows.iter()
            .map(|row| row.visible_mutation_count)
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(handle_ids),
            Arc::new(record_versions),
            Arc::new(lifecycles),
            Arc::new(created_at),
            Arc::new(updated_at),
            Arc::new(expires_at),
            Arc::new(prepared_at),
            Arc::new(committing_at),
            Arc::new(visible_at),
            Arc::new(terminal_at),
            Arc::new(mutation_count),
            Arc::new(visible_mutation_count),
        ],
    )
    .map_err(|error| CatalogError::Parquet {
        message: format!("transaction handle catalog record batch build failed: {error}"),
    })?;
    write_single_batch(schema, &batch)
}

/// Writes one `system.catalog.audit` projection file.
///
/// Rows are written in the given order with the module's fixed writer
/// properties and no timestamps, so within one build of the `parquet` crate
/// identical rows always produce identical bytes; the projection materializer
/// relies on that to accept an at-least-once rewrite of an existing file. The
/// footer's `created_by` is the `parquet` crate's version string and its
/// writer defaults can change between releases, so a redelivery across such
/// a version change finds different bytes and fails closed (the intent is
/// quarantined), as the snapshot files already do.
///
/// # Errors
///
/// Returns a validation error when a row's `logical_sequence` exceeds
/// `i64::MAX`, or an error if the record batch or Parquet file cannot be
/// built.
pub fn write_audit_records(rows: &[CatalogAuditRow]) -> Result<Bytes> {
    let schema = audit_schema();
    let logical_sequences = rows
        .iter()
        .map(|row| {
            i64::try_from(row.logical_sequence).map_err(|_| CatalogError::Validation {
                message: format!(
                    "catalog audit logical_sequence {} exceeds the Int64 column",
                    row.logical_sequence
                ),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let record_versions = UInt32Array::from(
        rows.iter()
            .map(|row| row.record_version)
            .collect::<Vec<_>>(),
    );
    let operation_ids = StringArray::from(
        rows.iter()
            .map(|row| Some(row.operation_id.as_str()))
            .collect::<Vec<_>>(),
    );
    let operation_families = StringArray::from(
        rows.iter()
            .map(|row| Some(row.operation_family.as_str()))
            .collect::<Vec<_>>(),
    );
    let request_digests = StringArray::from(
        rows.iter()
            .map(|row| Some(row.request_digest.as_str()))
            .collect::<Vec<_>>(),
    );
    let actors = StringArray::from(
        rows.iter()
            .map(|row| Some(row.actor.as_str()))
            .collect::<Vec<_>>(),
    );
    let occurred_at = Int64Array::from(
        rows.iter()
            .map(|row| row.occurred_at_ms)
            .collect::<Vec<_>>(),
    );
    let authority_manifest_ids = StringArray::from(
        rows.iter()
            .map(|row| row.authority_manifest_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let logical_commit_ids = StringArray::from(
        rows.iter()
            .map(|row| row.logical_commit_id.as_deref())
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(record_versions),
            Arc::new(operation_ids),
            Arc::new(operation_families),
            Arc::new(request_digests),
            Arc::new(actors),
            Arc::new(occurred_at),
            Arc::new(Int64Array::from(logical_sequences)),
            Arc::new(authority_manifest_ids),
            Arc::new(logical_commit_ids),
        ],
    )
    .map_err(|error| CatalogError::Parquet {
        message: format!("catalog audit record batch build failed: {error}"),
    })?;
    write_single_batch(schema, &batch)
}

const fn transaction_handle_lifecycle_name(status: ControlPlaneHandleStatus) -> &'static str {
    match status {
        ControlPlaneHandleStatus::Open => "OPEN",
        ControlPlaneHandleStatus::Preparing => "PREPARING",
        ControlPlaneHandleStatus::Prepared => "PREPARED",
        ControlPlaneHandleStatus::Committing => "COMMITTING",
        ControlPlaneHandleStatus::Visible => "VISIBLE",
        ControlPlaneHandleStatus::Aborted => "ABORTED",
        ControlPlaneHandleStatus::Expired => "EXPIRED",
        ControlPlaneHandleStatus::RepairRequired => "REPAIR_REQUIRED",
    }
}

fn read_batches(bytes: &Bytes) -> Result<Vec<RecordBatch>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
        .map_err(|e| CatalogError::Parquet {
            message: format!("parquet reader init failed: {e}"),
        })?
        .build()
        .map_err(|e| CatalogError::Parquet {
            message: format!("parquet reader build failed: {e}"),
        })?;

    let mut batches = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| CatalogError::Parquet {
            message: format!("parquet read batch failed: {e}"),
        })?;
        batches.push(batch);
    }
    Ok(batches)
}

fn col_string<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|e| CatalogError::InvariantViolation {
            message: format!("missing column '{name}': {e}"),
        })?;

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not StringArray"),
        })
}

fn col_string_optional<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<&'a StringArray>> {
    let Ok(idx) = batch.schema().index_of(name) else {
        return Ok(None);
    };

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .map(Some)
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not StringArray"),
        })
}

fn col_i64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|e| CatalogError::InvariantViolation {
            message: format!("missing column '{name}': {e}"),
        })?;

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not Int64Array"),
        })
}

fn col_u32<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a UInt32Array> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|e| CatalogError::InvariantViolation {
            message: format!("missing column '{name}': {e}"),
        })?;

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not UInt32Array"),
        })
}

fn col_i32<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int32Array> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|e| CatalogError::InvariantViolation {
            message: format!("missing column '{name}': {e}"),
        })?;

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not Int32Array"),
        })
}

fn col_f32<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Float32Array> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|e| CatalogError::InvariantViolation {
            message: format!("missing column '{name}': {e}"),
        })?;

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Float32Array>()
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not Float32Array"),
        })
}

fn col_bool<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BooleanArray> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|e| CatalogError::InvariantViolation {
            message: format!("missing column '{name}': {e}"),
        })?;

    batch
        .column(idx)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| CatalogError::InvariantViolation {
            message: format!("column '{name}' is not BooleanArray"),
        })
}

/// Reads `namespaces.parquet`.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid or required columns are
/// missing.
pub fn read_namespaces(bytes: &Bytes) -> Result<Vec<NamespaceRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let id = col_string(&batch, "id")?;
        let catalog_id = col_string_optional(&batch, "catalog_id")?;
        let name = col_string(&batch, "name")?;
        let description = col_string_optional(&batch, "description")?;
        let created_at = col_i64(&batch, "created_at")?;
        let updated_at = col_i64(&batch, "updated_at")?;
        let properties_json = col_string_optional(&batch, "properties_json")?;
        let storage_root = col_string_optional(&batch, "storage_root")?;

        let owners = col_string_optional(&batch, OWNER_PRINCIPAL_COLUMN)?;

        for row in 0..batch.num_rows() {
            out.push(NamespaceRecord {
                id: id.value(row).to_string(),
                catalog_id: catalog_id.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                name: name.value(row).to_string(),
                description: description.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                created_at: created_at.value(row),
                updated_at: updated_at.value(row),
                properties_json: properties_json.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                storage_root: storage_root.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                owner_principal_id: owners.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
            });
        }
    }
    Ok(out)
}

/// Reads `catalogs.parquet`.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid or required columns are
/// missing.
pub fn read_catalogs(bytes: &Bytes) -> Result<Vec<CatalogRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let id = col_string(&batch, "id")?;
        let name = col_string(&batch, "name")?;
        let description = col_string_optional(&batch, "description")?;
        let created_at = col_i64(&batch, "created_at")?;
        let updated_at = col_i64(&batch, "updated_at")?;
        let properties_json = col_string_optional(&batch, "properties_json")?;
        let storage_root = col_string_optional(&batch, "storage_root")?;

        let owners = col_string_optional(&batch, OWNER_PRINCIPAL_COLUMN)?;

        for row in 0..batch.num_rows() {
            out.push(CatalogRecord {
                id: id.value(row).to_string(),
                name: name.value(row).to_string(),
                description: description.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                created_at: created_at.value(row),
                updated_at: updated_at.value(row),
                properties_json: properties_json.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                storage_root: storage_root.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                owner_principal_id: owners.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
            });
        }
    }
    Ok(out)
}

/// Reads `tables.parquet`.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid or required columns are
/// missing.
pub fn read_tables(bytes: &Bytes) -> Result<Vec<TableRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let id = col_string(&batch, "id")?;
        let namespace_id = col_string(&batch, "namespace_id")?;
        let name = col_string(&batch, "name")?;
        let description = col_string_optional(&batch, "description")?;
        let location = col_string_optional(&batch, "location")?;
        let format = col_string_optional(&batch, "format")?;
        let created_at = col_i64(&batch, "created_at")?;
        let updated_at = col_i64(&batch, "updated_at")?;
        let table_type = col_string_optional(&batch, "table_type")?;
        let properties_json = col_string_optional(&batch, "properties_json")?;

        let owners = col_string_optional(&batch, OWNER_PRINCIPAL_COLUMN)?;

        for row in 0..batch.num_rows() {
            out.push(TableRecord {
                id: id.value(row).to_string(),
                namespace_id: namespace_id.value(row).to_string(),
                name: name.value(row).to_string(),
                description: description.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                location: location.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                format: format.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                created_at: created_at.value(row),
                updated_at: updated_at.value(row),
                table_type: table_type.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                properties_json: properties_json.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                owner_principal_id: owners.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
            });
        }
    }
    Ok(out)
}

/// Reads `columns.parquet`.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid or required columns are
/// missing.
pub fn read_columns(bytes: &Bytes) -> Result<Vec<ColumnRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let id = col_string(&batch, "id")?;
        let table_id = col_string(&batch, "table_id")?;
        let name = col_string(&batch, "name")?;
        let data_type = col_string(&batch, "data_type")?;
        let is_nullable = col_bool(&batch, "is_nullable")?;
        let ordinal = col_i32(&batch, "ordinal")?;
        let description = col_string_optional(&batch, "description")?;

        for row in 0..batch.num_rows() {
            out.push(ColumnRecord {
                id: id.value(row).to_string(),
                table_id: table_id.value(row).to_string(),
                name: name.value(row).to_string(),
                data_type: data_type.value(row).to_string(),
                is_nullable: is_nullable.value(row),
                ordinal: ordinal.value(row),
                description: description.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
            });
        }
    }
    Ok(out)
}

/// Reads `lineage_edges.parquet`.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid or required columns are
/// missing.
pub fn read_lineage_edges(bytes: &Bytes) -> Result<Vec<LineageEdgeRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let id = col_string(&batch, "id")?;
        let source_id = col_string(&batch, "source_id")?;
        let target_id = col_string(&batch, "target_id")?;
        let edge_type = col_string(&batch, "edge_type")?;
        let run_id = col_string_optional(&batch, "run_id")?;
        let created_at = col_i64(&batch, "created_at")?;

        for row in 0..batch.num_rows() {
            out.push(LineageEdgeRecord {
                id: id.value(row).to_string(),
                source_id: source_id.value(row).to_string(),
                target_id: target_id.value(row).to_string(),
                edge_type: edge_type.value(row).to_string(),
                run_id: run_id.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                created_at: created_at.value(row),
            });
        }
    }
    Ok(out)
}

/// Reads `token_postings.parquet`.
///
/// # Errors
/// Returns an error if parquet deserialization or column extraction fails.
pub fn read_search_postings(bytes: &Bytes) -> Result<Vec<SearchPostingRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let token = col_string(&batch, "token")?;
        let token_norm = col_string(&batch, "token_norm")?;
        let doc_type = col_string(&batch, "doc_type")?;
        let doc_id = col_string(&batch, "doc_id")?;
        let field = col_string(&batch, "field")?;
        let score = col_f32(&batch, "score")?;

        for row in 0..batch.num_rows() {
            out.push(SearchPostingRecord {
                token: token.value(row).to_string(),
                token_norm: token_norm.value(row).to_string(),
                doc_type: doc_type.value(row).to_string(),
                doc_id: doc_id.value(row).to_string(),
                field: field.value(row).to_string(),
                score: score.value(row),
            });
        }
    }
    Ok(out)
}

/// Reads `commits.parquet`.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid or required columns are
/// missing.
pub fn read_commits(bytes: &Bytes) -> Result<Vec<CatalogCommitRecord>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let commit_ulid = col_string(&batch, "commit_ulid")?;
        let manifest_id = col_string_optional(&batch, "manifest_id")?;
        let event_witnesses_json = col_string_optional(&batch, "event_witnesses_json")?;
        let snapshot_version = col_i64(&batch, "snapshot_version")?;
        let published_at = col_i64(&batch, "published_at")?;
        let fencing_token = col_i64(&batch, "fencing_token")?;
        let watermark_event_id = col_string_optional(&batch, "watermark_event_id")?;
        let operation = col_string_optional(&batch, "operation")?;
        let object_type = col_string_optional(&batch, "object_type")?;
        let object_id = col_string_optional(&batch, "object_id")?;
        let object_name = col_string_optional(&batch, "object_name")?;

        for row in 0..batch.num_rows() {
            out.push(CatalogCommitRecord {
                commit_ulid: commit_ulid.value(row).to_string(),
                manifest_id: manifest_id.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                event_witnesses_json: event_witnesses_json.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                snapshot_version: snapshot_version.value(row),
                published_at: published_at.value(row),
                fencing_token: fencing_token.value(row),
                watermark_event_id: watermark_event_id.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                operation: operation.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                object_type: object_type.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                object_id: object_id.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
                object_name: object_name.and_then(|col| {
                    if col.is_null(row) {
                        None
                    } else {
                        Some(col.value(row).to_string())
                    }
                }),
            });
        }
    }
    Ok(out)
}

/// Reads one `system.catalog.audit` projection file.
///
/// # Errors
///
/// Returns an error if the Parquet payload is invalid, a column is missing or
/// mistyped, a required column holds nulls, or a `logical_sequence` is
/// negative.
pub fn read_audit_records(bytes: &Bytes) -> Result<Vec<CatalogAuditRow>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let record_version = col_u32(&batch, "record_version")?;
        let operation_id = col_string(&batch, "operation_id")?;
        let operation_family = col_string(&batch, "operation_family")?;
        let request_digest = col_string(&batch, "request_digest")?;
        let actor = col_string(&batch, "actor")?;
        let occurred_at_ms = col_i64(&batch, "occurred_at_ms")?;
        let logical_sequence = col_i64(&batch, "logical_sequence")?;
        let authority_manifest_id = col_string(&batch, "authority_manifest_id")?;
        let logical_commit_id = col_string(&batch, "logical_commit_id")?;
        let required: [&dyn arrow::array::Array; 7] = [
            record_version,
            operation_id,
            operation_family,
            request_digest,
            actor,
            occurred_at_ms,
            logical_sequence,
        ];
        if required.iter().any(|column| column.null_count() > 0) {
            return Err(CatalogError::InvariantViolation {
                message: "catalog audit file holds nulls in a required column".to_string(),
            });
        }
        let optional = |column: &StringArray, row: usize| {
            (!column.is_null(row)).then(|| column.value(row).to_string())
        };
        for row in 0..batch.num_rows() {
            let sequence = logical_sequence.value(row);
            out.push(CatalogAuditRow {
                record_version: record_version.value(row),
                operation_id: operation_id.value(row).to_string(),
                operation_family: operation_family.value(row).to_string(),
                request_digest: request_digest.value(row).to_string(),
                actor: actor.value(row).to_string(),
                occurred_at_ms: occurred_at_ms.value(row),
                logical_sequence: u64::try_from(sequence).map_err(|_| {
                    CatalogError::InvariantViolation {
                        message: format!("catalog audit logical_sequence {sequence} is negative"),
                    }
                })?,
                authority_manifest_id: optional(authority_manifest_id, row),
                logical_commit_id: optional(logical_commit_id, row),
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_namespaces_tolerates_missing_optional_columns() {
        // Simulate an "old" snapshot schema that predates optional columns.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            // NOTE: "catalog_id" intentionally omitted.
            Field::new("name", DataType::Utf8, false),
            // NOTE: "description" intentionally omitted.
            Field::new("created_at", DataType::Int64, false),
            Field::new("updated_at", DataType::Int64, false),
        ]));

        let ids = StringArray::from(vec![Some("ns_1")]);
        let names = StringArray::from(vec![Some("default")]);
        let created_at = Int64Array::from(vec![123_i64]);
        let updated_at = Int64Array::from(vec![123_i64]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(ids),
                Arc::new(names),
                Arc::new(created_at),
                Arc::new(updated_at),
            ],
        )
        .expect("record batch build");

        let bytes = write_single_batch(schema, &batch).expect("write parquet");
        let rows = read_namespaces(&bytes).expect("read namespaces");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "ns_1");
        assert_eq!(rows[0].catalog_id, None);
        assert_eq!(rows[0].name, "default");
        assert_eq!(rows[0].description, None);
        assert_eq!(rows[0].properties_json, None);
        assert_eq!(rows[0].storage_root, None);
    }

    fn parquet_field_names(bytes: &Bytes) -> Vec<String> {
        ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .expect("parquet")
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    }

    fn catalog_row(id: &str, owner: Option<&str>) -> CatalogRecord {
        CatalogRecord {
            id: id.into(),
            name: id.into(),
            description: None,
            created_at: 1,
            updated_at: 2,
            properties_json: None,
            storage_root: None,
            owner_principal_id: owner.map(str::to_string),
        }
    }

    fn namespace_row(id: &str, owner: Option<&str>) -> NamespaceRecord {
        NamespaceRecord {
            id: id.into(),
            catalog_id: Some("cat".into()),
            name: id.into(),
            description: None,
            created_at: 1,
            updated_at: 2,
            properties_json: None,
            storage_root: None,
            owner_principal_id: owner.map(str::to_string),
        }
    }

    fn table_row(id: &str, owner: Option<&str>) -> TableRecord {
        TableRecord {
            id: id.into(),
            namespace_id: "ns".into(),
            name: id.into(),
            description: None,
            location: None,
            format: Some("delta".into()),
            created_at: 1,
            updated_at: 2,
            table_type: None,
            properties_json: None,
            owner_principal_id: owner.map(str::to_string),
        }
    }

    /// Before the marker no row is owned, so every snapshot keeps exactly the
    /// pre-ADR-045 columns (ADR-045 section 14.3).
    #[test]
    fn unowned_snapshots_keep_exactly_the_old_columns() {
        let catalogs = write_catalogs(&[catalog_row("a", None)]).expect("write");
        let namespaces = write_namespaces(&[namespace_row("a", None)]).expect("write");
        let tables = write_tables(&[table_row("a", None)]).expect("write");
        for (bytes, old) in [
            (&catalogs, catalogs_schema()),
            (&namespaces, namespaces_schema()),
            (&tables, tables_schema()),
        ] {
            let names = parquet_field_names(bytes);
            assert!(!names.iter().any(|name| name == OWNER_PRINCIPAL_COLUMN));
            assert_eq!(
                names,
                old.fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(
            read_catalogs(&catalogs).expect("read")[0].owner_principal_id,
            None
        );
    }

    /// After the marker an owned row adds the nullable owner column. Owners
    /// round-trip, and unowned rows in the same snapshot stay null.
    #[test]
    fn owned_snapshots_add_the_nullable_owner_column_and_round_trip_owners() {
        let catalogs = vec![catalog_row("a", Some("alice")), catalog_row("b", None)];
        let bytes = write_catalogs(&catalogs).expect("write");
        assert_eq!(
            parquet_field_names(&bytes).last().map(String::as_str),
            Some(OWNER_PRINCIPAL_COLUMN)
        );
        assert_eq!(read_catalogs(&bytes).expect("read"), catalogs);

        let namespaces = vec![namespace_row("a", None), namespace_row("b", Some("bob"))];
        assert_eq!(
            read_namespaces(&write_namespaces(&namespaces).expect("write")).expect("read"),
            namespaces
        );
        let tables = vec![table_row("a", Some("carol"))];
        assert_eq!(
            read_tables(&write_tables(&tables).expect("write")).expect("read"),
            tables
        );
    }

    /// The golden schema is every column a snapshot may carry: the old
    /// columns plus the nullable owner column.
    #[test]
    fn golden_schemas_include_the_nullable_owner_column() {
        for schema in [catalog_schema(), namespace_schema(), table_schema()] {
            let field = schema
                .field_with_name(OWNER_PRINCIPAL_COLUMN)
                .expect("owner column");
            assert!(field.is_nullable());
            assert_eq!(field.data_type(), &DataType::Utf8);
        }
    }

    #[test]
    fn read_catalogs_tolerates_missing_optional_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            // NOTE: "description" intentionally omitted.
            Field::new("created_at", DataType::Int64, false),
            Field::new("updated_at", DataType::Int64, false),
        ]));

        let ids = StringArray::from(vec![Some("cat_1")]);
        let names = StringArray::from(vec![Some("main")]);
        let created_at = Int64Array::from(vec![123_i64]);
        let updated_at = Int64Array::from(vec![123_i64]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(ids),
                Arc::new(names),
                Arc::new(created_at),
                Arc::new(updated_at),
            ],
        )
        .expect("record batch build");

        let bytes = write_single_batch(schema, &batch).expect("write parquet");
        let rows = read_catalogs(&bytes).expect("read catalogs");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "cat_1");
        assert_eq!(rows[0].name, "main");
        assert_eq!(rows[0].description, None);
        assert_eq!(rows[0].properties_json, None);
        assert_eq!(rows[0].storage_root, None);
    }

    #[test]
    fn read_tables_tolerates_missing_optional_columns() {
        // Simulate an "old" snapshot schema that predates optional columns.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("namespace_id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            // NOTE: "description", "location", and "format" intentionally omitted.
            Field::new("created_at", DataType::Int64, false),
            Field::new("updated_at", DataType::Int64, false),
        ]));

        let ids = StringArray::from(vec![Some("tbl_1")]);
        let namespace_ids = StringArray::from(vec![Some("ns_1")]);
        let names = StringArray::from(vec![Some("users")]);
        let created_at = Int64Array::from(vec![123_i64]);
        let updated_at = Int64Array::from(vec![123_i64]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(ids),
                Arc::new(namespace_ids),
                Arc::new(names),
                Arc::new(created_at),
                Arc::new(updated_at),
            ],
        )
        .expect("record batch build");

        let bytes = write_single_batch(schema, &batch).expect("write parquet");
        let rows = read_tables(&bytes).expect("read tables");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "tbl_1");
        assert_eq!(rows[0].namespace_id, "ns_1");
        assert_eq!(rows[0].name, "users");
        assert_eq!(rows[0].description, None);
        assert_eq!(rows[0].location, None);
        assert_eq!(rows[0].format, None);
        assert_eq!(rows[0].table_type, None);
        assert_eq!(rows[0].properties_json, None);
    }

    #[test]
    fn read_columns_tolerates_missing_optional_columns() {
        // Simulate an "old" snapshot schema that predates optional columns.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("table_id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, false),
            Field::new("is_nullable", DataType::Boolean, false),
            Field::new("ordinal", DataType::Int32, false),
            // NOTE: "description" intentionally omitted.
        ]));

        let ids = StringArray::from(vec![Some("col_1")]);
        let table_ids = StringArray::from(vec![Some("tbl_1")]);
        let names = StringArray::from(vec![Some("user_id")]);
        let data_types = StringArray::from(vec![Some("STRING")]);
        let is_nullable = BooleanArray::from(vec![false]);
        let ordinal = Int32Array::from(vec![0_i32]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(ids),
                Arc::new(table_ids),
                Arc::new(names),
                Arc::new(data_types),
                Arc::new(is_nullable),
                Arc::new(ordinal),
            ],
        )
        .expect("record batch build");

        let bytes = write_single_batch(schema, &batch).expect("write parquet");
        let rows = read_columns(&bytes).expect("read columns");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "col_1");
        assert_eq!(rows[0].table_id, "tbl_1");
        assert_eq!(rows[0].name, "user_id");
        assert_eq!(rows[0].description, None);
    }

    #[test]
    fn read_lineage_edges_tolerates_missing_optional_columns() {
        // Simulate an "old" snapshot schema that predates optional columns.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("source_id", DataType::Utf8, false),
            Field::new("target_id", DataType::Utf8, false),
            Field::new("edge_type", DataType::Utf8, false),
            // NOTE: "run_id" intentionally omitted.
            Field::new("created_at", DataType::Int64, false),
        ]));

        let ids = StringArray::from(vec![Some("edge_1")]);
        let source_ids = StringArray::from(vec![Some("tbl_a")]);
        let target_ids = StringArray::from(vec![Some("tbl_b")]);
        let edge_types = StringArray::from(vec![Some("derives_from")]);
        let created_at = Int64Array::from(vec![123_i64]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(ids),
                Arc::new(source_ids),
                Arc::new(target_ids),
                Arc::new(edge_types),
                Arc::new(created_at),
            ],
        )
        .expect("record batch build");

        let bytes = write_single_batch(schema, &batch).expect("write parquet");
        let rows = read_lineage_edges(&bytes).expect("read lineage edges");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "edge_1");
        assert_eq!(rows[0].source_id, "tbl_a");
        assert_eq!(rows[0].target_id, "tbl_b");
        assert_eq!(rows[0].run_id, None);
    }

    #[test]
    fn read_commits_tolerates_missing_manifest_id_witness() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("commit_ulid", DataType::Utf8, false),
            Field::new("snapshot_version", DataType::Int64, false),
            Field::new("published_at", DataType::Int64, false),
            Field::new("fencing_token", DataType::Int64, false),
            Field::new("watermark_event_id", DataType::Utf8, true),
            Field::new("operation", DataType::Utf8, true),
            Field::new("object_type", DataType::Utf8, true),
            Field::new("object_id", DataType::Utf8, true),
            Field::new("object_name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("01ARZ3NDEKTSV4RRFFQ69G5FAV")])),
                Arc::new(Int64Array::from(vec![1_i64])),
                Arc::new(Int64Array::from(vec![123_i64])),
                Arc::new(Int64Array::from(vec![7_i64])),
                Arc::new(StringArray::from(vec![Some("01ARZ3NDEKTSV4RRFFQ69G5FAW")])),
                Arc::new(StringArray::from(vec![Some("catalog_created")])),
                Arc::new(StringArray::from(vec![Some("catalog")])),
                Arc::new(StringArray::from(vec![Some("catalog-id")])),
                Arc::new(StringArray::from(vec![Some("main")])),
            ],
        )
        .expect("record batch build");

        let bytes = write_single_batch(schema, &batch).expect("write legacy commits parquet");
        let rows = read_commits(&bytes).expect("read legacy commits parquet");

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].manifest_id, None);
        assert_eq!(rows[0].event_witnesses_json, None);
    }

    #[test]
    fn catalog_commit_event_witnesses_are_canonical_sorted_and_unique() {
        let first = CatalogCommitEventWitness {
            event_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
            event_sha256: format!("sha256:{}", "a".repeat(64)),
        };
        let second = CatalogCommitEventWitness {
            event_id: "01ARZ3NDEKTSV4RRFFQ69G5FAW".to_string(),
            event_sha256: format!("sha256:{}", "b".repeat(64)),
        };
        let encoded = encode_catalog_commit_event_witnesses(vec![second.clone(), first.clone()])
            .expect("encode canonical witnesses");

        assert_eq!(
            decode_catalog_commit_event_witnesses(&encoded).expect("decode canonical witnesses"),
            vec![first.clone(), second.clone()],
        );
        assert!(
            decode_catalog_commit_event_witnesses("[]").is_err(),
            "an empty witness set is not a catalog commit"
        );
        assert!(
            encode_catalog_commit_event_witnesses(vec![first.clone(), first.clone()]).is_err(),
            "duplicate event IDs must fail closed"
        );
        assert!(
            decode_catalog_commit_event_witnesses(&format!(
                r#"[{{"eventId":"{}","eventSha256":"sha256:{}"}}]"#,
                second.event_id,
                "A".repeat(64),
            ))
            .is_err(),
            "event digests must use canonical lowercase hex"
        );
        let reversed = serde_json::to_string(&vec![second, first]).expect("encode reversed list");
        assert!(
            decode_catalog_commit_event_witnesses(&reversed).is_err(),
            "stored witness order must be canonical"
        );
    }

    fn audit_row_v1() -> CatalogAuditRow {
        CatalogAuditRow {
            record_version: 1,
            operation_id: "op-v1".to_string(),
            operation_family: "create_catalog".to_string(),
            request_digest: "11".repeat(32),
            actor: "api".to_string(),
            occurred_at_ms: 1_800_000_000_000,
            logical_sequence: 7,
            authority_manifest_id: Some("manifest-7".to_string()),
            logical_commit_id: None,
        }
    }

    /// A bounded-format row. Nothing materializes one today, but the
    /// reserved `logical_commit_id` column must still round-trip.
    fn audit_row_v2() -> CatalogAuditRow {
        CatalogAuditRow {
            record_version: 2,
            operation_id: "op-v2".to_string(),
            operation_family: "delete_catalog".to_string(),
            request_digest: "22".repeat(32),
            actor: "api".to_string(),
            occurred_at_ms: 1_800_000_000_001,
            logical_sequence: u64::try_from(i64::MAX).expect("i64::MAX fits in u64"),
            authority_manifest_id: None,
            logical_commit_id: Some("33".repeat(32)),
        }
    }

    #[test]
    fn audit_records_round_trip_both_row_shapes_under_the_published_schema() {
        let rows = vec![audit_row_v1(), audit_row_v2()];
        let bytes = write_audit_records(&rows).expect("write audit records");
        assert_eq!(
            read_audit_records(&bytes).expect("read audit records"),
            rows
        );

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).expect("parquet reader");
        assert_eq!(reader.schema().fields(), catalog_audit_schema().fields());
        let expected = [
            ("record_version", DataType::UInt32, false),
            ("operation_id", DataType::Utf8, false),
            ("operation_family", DataType::Utf8, false),
            ("request_digest", DataType::Utf8, false),
            ("actor", DataType::Utf8, false),
            ("occurred_at_ms", DataType::Int64, false),
            ("logical_sequence", DataType::Int64, false),
            ("authority_manifest_id", DataType::Utf8, true),
            ("logical_commit_id", DataType::Utf8, true),
        ];
        let schema = catalog_audit_schema();
        assert_eq!(schema.fields().len(), expected.len());
        for (field, (name, data_type, nullable)) in schema.fields().iter().zip(expected) {
            assert_eq!(field.name(), name);
            assert_eq!(field.data_type(), &data_type);
            assert_eq!(field.is_nullable(), nullable, "{name} nullability");
        }
    }

    #[test]
    fn audit_record_files_are_byte_identical_for_identical_rows() {
        use sha2::{Digest, Sha256};

        let rows = [audit_row_v1()];
        let first = write_audit_records(&rows).expect("first write");
        // SHA-256 of the deterministic audit_row_v1() fixture written by Parquet 54.3.1,
        // including the created_by footer. On redelivery, the materializer compares the
        // actual stored bytes and quarantines the intent if they differ.
        assert_eq!(
            hex::encode(Sha256::digest(&first)),
            "e010a232eed59489f995c6388c27e36011d1eb74e741cd0f8984450feb70bba1"
        );
        let second = write_audit_records(&rows).expect("second write");
        assert_eq!(
            first, second,
            "an at-least-once rewrite must reproduce the bytes"
        );
        assert_ne!(
            first,
            write_audit_records(&[audit_row_v2()]).expect("different rows"),
            "different rows produce a different file"
        );
    }

    #[test]
    fn audit_records_reject_a_logical_sequence_beyond_the_int64_column() {
        let mut row = audit_row_v1();
        row.logical_sequence = u64::try_from(i64::MAX).expect("i64::MAX fits in u64") + 1;
        let error = write_audit_records(&[row]).expect_err("the sequence overflows Int64");
        assert!(
            matches!(error, CatalogError::Validation { ref message } if message.contains("logical_sequence")),
            "unexpected error: {error}"
        );
    }
}
