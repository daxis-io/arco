//! Orchestration compactor for event-to-Parquet projection.
//!
//! The compactor is the sole writer of Parquet files (IAM-enforced per ADR-018).
//! It processes events from the ledger and produces:
//!
//! - **Base snapshots**: Full Parquet files periodically merged
//! - **L0 deltas**: Small Parquet files for near-real-time visibility
//! - **Ledger rebuilds**: Deterministic replay from explicit ledger manifests
//!
//! Controllers read base + L0 deltas from the manifest (never the ledger).

pub(super) mod bootstrap;
pub mod fold;
pub mod manifest;
pub mod parquet_util;
pub(super) mod pointer;
pub mod reconciler;
pub mod service;

pub use fold::*;
pub use manifest::*;
pub use parquet_util::*;
pub use reconciler::{
    OrchestrationManifestChainCycle, OrchestrationManifestChainHop,
    OrchestrationManifestChainLegacyRootLink, OrchestrationManifestPointerMissing,
    OrchestrationReconciler, OrchestrationReconciliationPolicy, OrchestrationReconciliationReport,
    OrchestrationRepairResult, OrchestrationRepairScope,
};
pub(in crate::orchestration) use service::changes_state;
pub use service::{
    CompactionResult, CompactionVisibility, DurabilityMode, MicroCompactor, RetentionLimits,
};
