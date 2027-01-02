//! # arco-catalog
//!
//! Catalog service for the Arco serverless lakehouse infrastructure.
//!
//! This crate implements the catalog domain, providing:
//!
//! - **Catalog Registry**: Discover and manage catalogs, schemas, and tables
//! - **Lineage Tracking**: Execution-based lineage captured from real runs
//! - **Search**: Fast discovery of assets across the catalog
//! - **Parquet-Native Storage**: Metadata stored as queryable Parquet files
//!
//! ## Architecture
//!
//! The catalog uses a two-tier consistency model:
//!
//! - **Tier 1 (Strong Consistency)**: API mutations append tier1 DDL events and
//!   then synchronously compact/publish immutable manifest snapshots via
//!   `CatalogWriter` + `SyncCompactor`
//! - **Tier 2 (Eventual Consistency)**: High-volume operational facts (lineage events,
//!   run metadata) are written to an append-only event log and periodically compacted
//!
//! `Tier1Writer` still exists for low-level/bootstrap flows and tests, but it is no
//! longer the primary API write path.
//!
//! ## Storage Layout
//!
//! All catalog data is scoped to tenant/workspace isolation boundaries using
//! key=value path segments (grep-friendly, self-documenting):
//!
//! ```text
//! tenant={tenant}/workspace={workspace}/
//! ├── manifests/
//! │   ├── root.manifest.json            # Stable entrypoint for readers
//! │   ├── catalog.manifest.json         # Legacy compatibility mirror
//! │   ├── catalog.pointer.json          # Immutable snapshot visibility gate
//! │   ├── catalog/{manifest_id}.json    # Immutable catalog snapshots
//! │   ├── lineage.manifest.json         # Legacy compatibility mirror
//! │   ├── lineage.pointer.json
//! │   ├── lineage/{manifest_id}.json
//! │   ├── search.manifest.json          # Legacy compatibility mirror
//! │   ├── search.pointer.json
//! │   └── search/{manifest_id}.json
//! ├── locks/
//! │   ├── catalog.lock.json         # Distributed lock per domain
//! │   ├── lineage.lock.json
//! │   ├── executions.lock.json
//! │   └── search.lock.json
//! ├── commits/                      # Tier 1 audit chain (per domain)
//! ├── snapshots/                    # Tier 1: Immutable snapshots (Parquet)
//! └── ledger/                       # Tier 2: Append-only event log
//! ```
//!
//! The multi-file manifest structure reduces contention by separating domains
//! (catalog, lineage, executions, search) into independent files.
//!
//! ## Example
//!
//! ```rust,ignore
//! use std::sync::Arc;
//!
//! use arco_catalog::{CatalogWriter, Tier1Compactor};
//! use arco_core::ScopedStorage;
//!
//! // Create workspace-scoped storage
//! let storage = ScopedStorage::new(backend, "acme-corp", "production")?;
//! let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
//!
//! // API writes go through the facade and publish immutable snapshots synchronously.
//! let writer = CatalogWriter::new(storage).with_sync_compactor(compactor);
//! // writer.create_schema("default", "sales", None, Default::default()).await?;
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![deny(rust_2018_idioms)]
#![warn(clippy::pedantic)]
#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod analytical_publication;
pub mod asset;
pub mod audit;
pub mod authz;
pub mod catalog_authority;
pub mod column_identity;
pub mod compactor;
pub mod credential_vending;
pub mod delta_replay_index;
pub mod error;
pub mod event_writer;
#[cfg(feature = "fault-injection")]
pub mod fault;
pub mod gc;
pub mod governance;
pub mod idempotency;
pub mod identity;
pub mod lock;
pub mod managed_delta;
// Record formats only. The readers that arrive with epoch version 4 remove this gate.
#[cfg(test)]
mod managed_delta_holds;
pub mod managed_delta_snapshot;
pub mod manifest;
pub mod metastore;
pub mod metrics;
pub mod objects;
pub mod parquet_util;
#[cfg(feature = "test-utils")]
pub mod qualification_inline;
mod read_model;
pub mod reader;
pub mod reconciler;
pub mod retention_coordination;
pub mod search_tombstone;
mod state;
pub mod state_store;
pub mod storage_allocation;
pub mod storage_governance;
pub mod sync_compactor;
pub mod table_location;
pub mod tier1_compactor;
pub mod tier1_events;
pub mod tier1_snapshot;
pub mod tier1_state;
pub mod tier1_writer;
mod workspace_io_budget;
pub mod workspace_restore;
pub mod workspace_snapshot;
pub mod workspace_snapshot_service;
pub mod write_options;
pub mod writer;

// Re-export main types at crate root
pub use asset::{Asset, AssetFormat, AssetKey, AssetKeyError, CreateAssetRequest};
pub use catalog_authority::{
    AuditRetentionReport, CATALOG_AUDIT_PROJECTION_PREFIX, CATALOG_AUDIT_RETENTION_DAYS,
    CATALOG_PARQUET_PROJECTION_CONSUMER_ID, CATALOG_RECEIPT_RETENTION_MS, CatalogAuthority,
    CatalogAuthorityBinding, CatalogAuthorityBindings, CatalogAuthorityKind, CatalogListPage,
    CatalogListRequest, CatalogProjectionMaterializer, CatalogProjectionNotifier,
    ControlCatalogAuthority, KeyedTableReplay, MutationTarget, TableExpectation, TableRegistration,
    catalog_audit_artifact_path, catalog_audit_partition, catalog_restore_key_policy,
    catalog_restore_participant,
};
pub use compactor::{CompactionResult, Compactor, MaterializationRecord};
pub use error::{CatalogError, Result};
pub use event_writer::EventWriter;
pub use idempotency::{
    CatalogIdempotencyMarker, CatalogOperation, ClaimResult, DEFAULT_STALE_TIMEOUT, FinalizeResult,
    IdempotencyCheck, IdempotencyStatus, IdempotencyStoreImpl, ObjectVersion, ReplayBindings,
    TakeoverResult, canonical_request_hash, check_idempotency, check_idempotency_bound,
    validate_uuidv7,
};
pub use lock::{DistributedLock, LockGuard, LockInfo};
pub use manifest::{
    CatalogDomainManifest, CatalogManifest, CommitRecord, CompactionMetadata, CoreManifest,
    DomainManifestPointer, ExecutionManifest, ExecutionsManifest, GovernanceManifest,
    LineageManifest, RootManifest, SearchManifest, format_manifest_id, next_manifest_id,
    parse_manifest_id,
};
pub use reader::{
    CatalogReader, LineageGraph, SignedUrl, SnapshotFreshness, is_projection_only_artifact,
};
pub use reconciler::{
    Reconciler, ReconciliationIssue, ReconciliationReport, RepairResult, RepairScope,
};
pub use retention_coordination::{
    RETENTION_MUTATION_EPOCH_PATH, RecoveredRetentionEpoch, RetentionMutationKind,
    recover_stale_retention_epoch,
};
pub use search_tombstone::{SearchTombstone, TombstoneBatch, TombstoneReason};
pub use state_store::{
    ArcoStateAdmin, ArcoStateReader, ArcoStateStore, ArcoStateTxn, CheckpointOptions,
    CheckpointToken, CommitOutcome, ControlMvpMaintenanceOutcome, ControlMvpMaintenanceWorker,
    ControlMvpOutboxTrimTarget, ControlMvpPaths, ControlMvpProjectionOutboxRecord,
    ControlMvpReadCache, ControlMvpReadCacheConfig, ControlMvpReadCachePoolStatistics,
    ControlMvpReadCacheStatistics, ControlMvpResolvedRestoreNotice, ControlMvpRestoreFenceWitness,
    ControlMvpRestoreNoticeView, ControlMvpRestoreParticipant, ControlMvpRestorePlan,
    ControlMvpRestorePlanV7, ControlMvpStateStore, ControlMvpTxn, CurrentStateStore,
    DurableAuthorityBinding, DurableMaintenanceWorker, KeyRange, KvPair, LayoutMaintenanceIntentV1,
    LayoutMaintenanceReason, MAX_SCAN_PAGE_BYTES, MAX_SCAN_PAGE_ROWS, MAX_SCAN_PAGE_SEGMENTS,
    MaintenanceJobId, MaintenanceKind, MaintenanceProgress, MaintenanceStatus, ModelCommitRecord,
    ModelStateStore, ModelWrite, PersistedAuthorityAdapter, PersistedAuthorityKind,
    PersistedAuthorityReference, PersistedRestoreParticipantPlan, PredicateInputSet,
    PreparedMaintenance, PreparedRetainedSource, ProjectionIntentV1, PurgedCounts,
    RestoreAdvanceContext, RestoreAttemptIdentity, RestoreKeyPolicy, RestoreParticipantAdvance,
    RestoreParticipantInspection, RestoredAuthorityEvidence, RetainedSourceCaptureContext,
    ScanContinuation, ScanPage, ScanRequest, StateRestoreParticipant, StateScope,
    StateStoreBindingIdentity, StateStoreCapabilities, StateToken, TxnOptions, VersionedValue,
    control_mvp_outbox_event_id,
};
pub use sync_compactor::SyncCompactor;
pub use tier1_compactor::{Tier1CompactionError, Tier1CompactionResult, Tier1Compactor};
pub use tier1_events::{CatalogDdlEvent, LineageDdlEvent};
pub use tier1_writer::Tier1Writer;
pub use write_options::{IdempotencyKey, SnapshotVersion, WriteOptions};
pub use writer::{
    Catalog, CatalogPatch, CatalogWriter, Column, ColumnDefinition, EventSource, LineageEdge,
    Namespace, RegisterTableInSchemaRequest, RegisterTableRequest, Schema, SchemaPatch, Table,
    TablePatch,
};

/// Creates a publish permit issuer for sync compaction.
///
/// # Safety
///
/// Callers MUST validate the fencing token against the current lock state before
/// calling this function. Normal code paths should use `LockGuard::permit_issuer()`.
#[must_use]
pub fn sync_compact_permit_issuer(
    fencing_token: u64,
    lock_path: &str,
) -> arco_core::publish::PermitIssuer {
    arco_core::lock::sync_compact_permit_issuer(lock_path, fencing_token)
}

/// Prelude module for convenient imports.
pub mod prelude {
    pub use crate::asset::{Asset, AssetFormat, AssetKey, CreateAssetRequest};
    pub use crate::manifest::{CatalogDomainManifest, CatalogManifest, CommitRecord, RootManifest};
    pub use crate::reader::CatalogReader;
    pub use crate::tier1_writer::Tier1Writer;
    pub use crate::write_options::{IdempotencyKey, SnapshotVersion, WriteOptions};
    pub use crate::writer::{CatalogWriter, Namespace, Schema};
}
