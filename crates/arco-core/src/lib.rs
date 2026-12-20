//! # arco-core
//!
//! Core abstractions for the Arco serverless lakehouse infrastructure.
//!
//! This crate provides the foundational types and traits used across all Arco components:
//!
//! - **Tenant Context**: Multi-tenant isolation primitives
//! - **Identifiers**: Strongly-typed IDs for assets, runs, and other entities
//! - **Storage Traits**: Abstract storage interfaces for catalog and orchestration
//! - **Error Types**: Shared error definitions and result types
//! - **Serialization Helpers**: Canonical encoding for deterministic snapshots
//!
//! ## Crate Boundary
//!
//! `arco-core` is the **only** crate allowed to define shared primitives.
//! All cross-component interaction happens via explicitly versioned contracts
//! defined in this crate.
//!
//! ## Example
//!
//! ```rust
//! use arco_core::prelude::*;
//!
//! // Create a tenant context
//! let tenant = TenantId::new("acme-corp");
//!
//! // Generate a unique asset ID
//! let asset_id = AssetId::generate();
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![deny(rust_2018_idioms)]
#![warn(clippy::pedantic)]

pub mod audit;
pub mod authority_root;
pub mod authority_storage;
pub mod backpressure;
pub mod canonical_json;
pub mod catalog_event;
pub mod catalog_paths;
pub mod control_plane_scope;
pub mod control_plane_transactions;
pub mod error;
pub mod flow_paths;
pub mod id;
pub mod identity_storage;
pub mod internal_oidc;
pub mod lifecycle;
pub mod lock;
pub mod managed_delta_snapshot;
pub mod observability;
pub mod orchestration_compaction;
pub mod partition;
pub mod publish;
/// Shared repair backlog tracking helpers for automated repair loops.
pub mod repair_backlog;
pub mod replay_binding;
pub mod root_storage;
pub mod scoped_storage;
pub mod storage;
pub mod storage_keys;
pub mod storage_traits;
pub mod sync_compact;
pub mod table_format;
pub mod task_tokens;
pub mod tenant;

/// Prelude module for convenient imports.
///
/// # Example
///
/// ```rust
/// use arco_core::prelude::*;
/// ```
pub mod prelude {
    pub use crate::authority_root::{AuthorityRoot, AuthorityScope};
    pub use crate::authority_storage::{AuthorityWritePrecondition, ScopedAuthorityStore};
    pub use crate::catalog_event::{CatalogEvent, CatalogEventPayload};
    pub use crate::catalog_paths::{CatalogDomain, CatalogPaths};
    pub use crate::control_plane_scope::ControlPlaneScope;
    pub use crate::control_plane_transactions::{
        CatalogTxReceipt, CatalogTxRecord, ControlPlaneIdempotencyRecord, ControlPlaneTxDomain,
        ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxRecord, ControlPlaneTxStatus,
        DomainCommit, OrchestrationTxReceipt, OrchestrationTxRecord, RootTxManifest,
        RootTxManifestDomain, RootTxReceipt, RootTxRecord,
    };
    pub use crate::error::{Error, Result};
    pub use crate::flow_paths::{ApiPaths, DeltaPaths, FlowPaths, IcebergPaths};
    pub use crate::id::{AssetId, EventId, MaterializationId, RunId, TaskId};
    pub use crate::identity_storage::IdentityStorage;
    pub use crate::lock::{DistributedLock, LockGuard, LockInfo};
    pub use crate::orchestration_compaction::{
        OrchestrationCompactRequest, OrchestrationCompactionResponse,
        OrchestrationRestoreCutRequest, OrchestrationSalvageRebuildRequest,
    };
    pub use crate::partition::{PartitionId, PartitionKey, PartitionKeyParseError, ScalarValue};
    pub use crate::publish::{FencingToken, PermitIssuer, PublishPermit, Publisher};
    pub use crate::root_storage::RootStorage;
    pub use crate::scoped_storage::{ScopedListPage, ScopedStorage};
    pub use crate::storage::{
        ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
    };
    pub use crate::storage_keys::{
        CommitKey, LedgerKey, LockKey, ManifestKey, QuarantineKey, SequenceKey, StateKey,
        StorageKey,
    };
    pub use crate::storage_traits::{
        CasStore, CommitPutStore, LedgerPutStore, ListStore, LockPutStore, MetaStore, ReadStore,
        SignedUrlStore, StatePutStore,
    };
    pub use crate::sync_compact::{SyncCompactRequest, SyncCompactResponse, VisibilityStatus};
    pub use crate::table_format::TableFormat;
    pub use crate::task_tokens::{
        DEFAULT_DISPATCH_TASK_TIMEOUT_SECONDS, DEFAULT_TASK_TOKEN_TTL_SECONDS,
        MAX_TASK_TOKEN_TTL_SECONDS, MIN_TASK_TOKEN_SECRET_BYTES, MintedTaskToken,
        TASK_TOKEN_CALLBACK_GRACE_SECONDS, TaskTokenClaims, TaskTokenConfig, decode_task_token,
        mint_task_token, mint_task_token_for_attempt,
    };
    pub use crate::tenant::TenantId;
}

// Re-export key types at crate root for ergonomics
pub use authority_root::{AuthorityRoot, AuthorityScope};
pub use authority_storage::{AuthorityWritePrecondition, ScopedAuthorityStore};
pub use catalog_event::{CatalogEvent, CatalogEventPayload};
pub use catalog_paths::{CatalogDomain, CatalogPaths};
pub use control_plane_scope::ControlPlaneScope;
pub use control_plane_transactions::{
    CatalogTxReceipt, CatalogTxRecord, ControlPlaneIdempotencyRecord, ControlPlaneTxDomain,
    ControlPlaneTxKind, ControlPlaneTxPaths, ControlPlaneTxRecord, ControlPlaneTxStatus,
    DomainCommit, OrchestrationTxReceipt, OrchestrationTxRecord, RootTxManifest,
    RootTxManifestDomain, RootTxReceipt, RootTxRecord,
};
pub use error::{Error, Result};
pub use flow_paths::{ApiPaths, DeltaPaths, FlowPaths, IcebergPaths};
pub use id::{AssetId, EventId, MaterializationId, RunId, TaskId};
pub use identity_storage::IdentityStorage;
pub use internal_oidc::{
    InternalOidcConfig, InternalOidcError, InternalOidcVerifier, VerifiedPrincipal,
};
pub use lock::{DistributedLock, LockGuard, LockInfo};
pub use observability::{LogFormat, Redacted, init_logging};
pub use orchestration_compaction::{
    OrchestrationCompactRequest, OrchestrationCompactionResponse, OrchestrationRestoreCutRequest,
    OrchestrationSalvageRebuildRequest,
};
pub use partition::{PartitionId, PartitionKey, PartitionKeyParseError, ScalarValue};
pub use replay_binding::{BoundRoot, BoundScope, ReplayBinding, ReplayBindingMismatch};
pub use root_storage::RootStorage;
pub use scoped_storage::{ScopedListPage, ScopedStorage};
pub use storage::{
    BytesBackingOwnership, ClassifiedBytes, ListPage, MemoryBackend, ObjectMeta, StorageBackend,
    WritePrecondition, WriteResult,
};
pub use sync_compact::{SyncCompactRequest, SyncCompactResponse, VisibilityStatus};
pub use table_format::TableFormat;
pub use task_tokens::{
    DEFAULT_DISPATCH_TASK_TIMEOUT_SECONDS, DEFAULT_TASK_TOKEN_TTL_SECONDS,
    MAX_TASK_TOKEN_TTL_SECONDS, MIN_TASK_TOKEN_SECRET_BYTES, MintedTaskToken,
    TASK_TOKEN_CALLBACK_GRACE_SECONDS, TaskTokenClaims, TaskTokenConfig, decode_task_token,
    mint_task_token, mint_task_token_for_attempt,
};
pub use tenant::TenantId;

/// Opt-in deterministic inputs for credential-free measurement fixtures.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_inputs;

#[inline]
pub(crate) fn wall_clock() -> chrono::DateTime<chrono::Utc> {
    #[cfg(feature = "test-utils")]
    {
        test_inputs::now()
    }
    #[cfg(not(feature = "test-utils"))]
    {
        chrono::Utc::now()
    }
}
#[inline]
pub(crate) fn fresh_nonce() -> ulid::Ulid {
    #[cfg(feature = "test-utils")]
    {
        test_inputs::nonce()
    }
    #[cfg(not(feature = "test-utils"))]
    {
        ulid::Ulid::new()
    }
}
