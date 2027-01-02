//! Event-driven orchestration for Arco Flow.
//!
//! This module implements the orchestration domain following the unified platform
//! pattern (ADR-020). It provides:
//!
//! - **Event types**: `OrchestrationEvent` envelope with run, task, and timer events
//! - **Schemas**: Parquet schemas for runs, tasks, dependencies, timers, and outbox
//! - **Compaction**: Micro-compactor for near-real-time Parquet visibility
//! - **Controllers**: Stateless reconciliation from Parquet projections
//!
//! ## Architecture
//!
//! Controllers reconcile from Parquet projections (base snapshot + L0 deltas),
//! never from the ledger. This enables:
//!
//! - Horizontal scaling of controllers
//! - Read-only access to state (no coordination needed)
//! - Replayable decision-making
//!
//! ## Event Flow
//!
//! ```text
//! Worker/Controller → Event → Ledger → Compactor → Parquet → Controller
//!                       ↓
//!                  Pub/Sub notification
//!                       ↓
//!                  Micro-compactor
//! ```
//!
//! ## Key Design Decisions
//!
//! - **ADR-020**: Orchestration as unified domain
//! - **ADR-021**: Cloud Tasks naming convention (dual-identifier pattern)
//! - **ADR-022**: Per-edge dependency satisfaction for duplicate-safe readiness

pub mod accepted_plan;
pub mod callbacks;
pub mod compactor;
pub mod completion_record;
pub mod controllers;
pub mod dependency_release;
/// Operator-hosted Flow dispatcher routes.
pub mod dispatcher_service;
pub mod event_log;
pub mod events;
/// Helpers for flow controller services.
pub mod flow_service;
pub mod fold_capabilities;
pub mod ids;
pub mod interim_manifest_planning;
pub mod ledger;
#[cfg(test)]
#[allow(clippy::significant_drop_tightening)]
#[path = "../../examples/operator_owned_dispatcher/persistent_flow_backend.rs"]
mod persistent_flow_backend;
pub mod proto;
mod retry_policy;
pub mod run_key;
pub mod runtime;
pub mod selection;
pub mod state;
/// Operator-hosted Flow sweeper routes.
pub mod sweeper_service;
#[cfg(feature = "http-client")]
pub mod usage_completion;
pub mod worker_contract;
pub mod worker_pull;

pub use callbacks::{
    CallbackError, CallbackResult, ErrorCategory, HeartbeatRequest, HeartbeatResponse,
    TaskCompletedRequest, TaskCompletedResponse, TaskError, TaskMetrics, TaskOutput,
    TaskOutputVisibilityState, TaskStartedRequest, TaskStartedResponse, WorkerOutcome,
};
pub use ledger::{LedgerWriter, OrchestrationLedgerWriter};
pub use run_key::{
    FingerprintPolicy, ReservationResult, RunKeyReservation, get_reservation, reservation_path,
    reserve_run_key,
};
pub use selection::{
    AssetGraph, SelectionOptions, build_task_defs_for_selection, canonicalize_asset_key,
    compute_selection_fingerprint,
};
pub use worker_contract::WorkerDispatchEnvelope;
