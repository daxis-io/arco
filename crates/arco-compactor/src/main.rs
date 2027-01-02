//! # arco-compactor
//!
//! Compaction service for the Arco serverless lakehouse infrastructure.
//!
//! The compactor merges Tier 2 events into Tier 1 snapshots, maintaining
//! query performance while preserving the append-only event history.
//!
//! ## Modes
//!
//! - **Service Mode**: Runs continuously with HTTP health endpoints
//! - **CLI Mode**: Manual compaction for debugging or recovery
//!
//! ## Health Endpoints
//!
//! - `GET /health` - Shallow liveness check (always 200)
//! - `GET /ready` - Readiness check with compaction health status
//!
//! With `ARCO_METRICS_ADDR` set, an internal operations listener serves
//! `/metrics`, `/health` and `/ready` on that address as well.
//!
//! ## Shutdown
//!
//! `SIGTERM`/`SIGINT` stop the listener and the compaction and repair loops
//! from starting new cycles; the running cycle and in-flight requests get
//! `ARCO_SHUTDOWN_TIMEOUT_SECONDS` (default 30) to finish before exit 0.
//!
//! ## Usage
//!
//! ```bash
//! # Run as service (default)
//! arco-compactor serve --port 8081
//!
//! # Container healthcheck (no curl needed): exit 0 healthy, 1 otherwise
//! arco-compactor healthcheck --ready
//!
//! # Manual compaction
//! arco-compactor compact --tenant acme-corp
//!
//! # Dry run
//! arco-compactor compact --tenant acme-corp --dry-run
//! ```

#![forbid(unsafe_code)]
#![deny(rust_2018_idioms)]

pub mod anti_entropy;
mod metrics;
pub mod notification_consumer;
pub mod sync_compact;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand, builder::TypedValueParser};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use arco_catalog::reconciler::IssueType;
use arco_catalog::{Compactor, Reconciler, ReconciliationReport, RepairResult, RepairScope};
use arco_core::lifecycle::{
    AbortOnDrop, HealthcheckArgs, Lifecycle, ProbeTarget, Shutdown, USAGE_ERROR_EXIT_CODE,
    run_healthcheck,
};
use arco_core::repair_backlog::RepairBacklogEntry;
use arco_core::scoped_storage::ScopedStorage;
use arco_core::{
    CatalogDomain, InternalOidcConfig, InternalOidcError, InternalOidcVerifier, Redacted,
};
use arco_storage::from_bucket;

use crate::notification_consumer::{
    EventNotification, NotificationConsumer, NotificationConsumerConfig,
};

// ============================================================================
// CLI Arguments
// ============================================================================

const COMPACTION_DOMAINS: [&str; 4] = ["catalog", "lineage", "executions", "search"];
/// Domains the automatic anti-entropy pass repairs.
///
/// `catalog` is left out on purpose. A pass cannot tell a missed catalog event
/// from one that compaction refused for a stale fencing token, and applying a
/// refused event can revert a newer acknowledged update (#890). `CatalogWriter`
/// waits for its own compaction, so it never acknowledges an unapplied event.
/// Code that appends catalog events directly must compact them itself.
const AUTO_ANTI_ENTROPY_DOMAINS: [CatalogDomain; 2] =
    [CatalogDomain::Lineage, CatalogDomain::Executions];
const COMPACTION_LAG_UPDATE_SECS: u64 = 30;
const ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV: &str = "ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE";
const ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV: &str =
    "ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS";
const ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV: &str = "ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE";
const ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS_ENV: &str =
    "ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum RepairAutomationMode {
    #[default]
    Disabled,
    DryRun,
    Enforce,
}

impl RepairAutomationMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::DryRun => "dry_run",
            Self::Enforce => "enforce",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::Disabled),
            "dry_run" => Ok(Self::DryRun),
            "enforce" => Ok(Self::Enforce),
            other => Err(anyhow!(
                "invalid {ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV}: expected disabled|dry_run|enforce, got {other}"
            )),
        }
    }
}

#[derive(Clone, Debug)]
struct RepairAutomationConfig {
    mode: RepairAutomationMode,
    interval: Duration,
    scope: RepairScope,
    domains: Vec<CatalogDomain>,
}

impl Default for RepairAutomationConfig {
    fn default() -> Self {
        Self {
            // Destructive automation is opt-in: the default reports findings
            // without deleting anything. Set
            // ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce to enable
            // enforcement deliberately (#357).
            mode: RepairAutomationMode::DryRun,
            interval: Duration::from_mins(5),
            scope: RepairScope::Full,
            domains: vec![
                CatalogDomain::Catalog,
                CatalogDomain::Lineage,
                CatalogDomain::Search,
            ],
        }
    }
}

impl RepairAutomationConfig {
    fn from_env() -> Result<Self> {
        Self::from_env_reader(|key| std::env::var(key).ok())
    }

    fn from_env_reader<F>(mut read_env: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let mut config = Self::default();

        if let Some(raw) = read_env(ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV) {
            config.mode = RepairAutomationMode::parse(&raw)?;
        }
        if let Some(raw) = read_env(ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV) {
            let secs = raw.parse::<u64>().map_err(|_| {
                anyhow!(
                    "invalid {ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS_ENV}: expected u64 seconds"
                )
            })?;
            config.interval = Duration::from_secs(secs.max(1));
        }
        if let Some(raw) = read_env(ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV) {
            config.scope = match raw.trim().to_ascii_lowercase().as_str() {
                "current_head_only" => RepairScope::CurrentHeadOnly,
                "full" => RepairScope::Full,
                other => {
                    return Err(anyhow!(
                        "invalid {ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE_ENV}: expected current_head_only|full, got {other}"
                    ));
                }
            };
        }
        if let Some(raw) = read_env(ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS_ENV) {
            let mut domains = Vec::new();
            for value in raw
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
            {
                let domain = parse_catalog_domain(value).map_err(anyhow::Error::msg)?;
                if !domains.contains(&domain) {
                    domains.push(domain);
                }
            }
            if !domains.is_empty() {
                config.domains = domains;
            }
        }

        Ok(config)
    }
}

#[derive(Debug, Default)]
struct RepairBacklogTracker {
    domains: HashMap<CatalogDomain, RepairBacklogEntry>,
}

/// Arco catalog compactor.
#[derive(Debug, Parser)]
#[command(name = "arco-compactor")]
#[command(about = "Compacts Tier 2 events into Tier 1 snapshots")]
#[command(version)]
struct Args {
    /// Tenant ID for scoped compaction (single-tenant service mode).
    #[arg(long, env = "ARCO_TENANT_ID", global = true)]
    tenant_id: Option<String>,

    /// Workspace ID for scoped compaction (single-tenant service mode).
    #[arg(long, env = "ARCO_WORKSPACE_ID", global = true)]
    workspace_id: Option<String>,

    /// Object storage bucket name (e.g., `my-bucket`, `gs://my-bucket`, `s3://my-bucket`).
    #[arg(long, env = "ARCO_STORAGE_BUCKET", global = true)]
    storage_bucket: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run as a service with health endpoints.
    Serve {
        /// HTTP port for health endpoints.
        #[arg(long, env = "ARCO_COMPACTOR_PORT", default_value = "8081")]
        port: u16,

        /// Compaction interval in seconds.
        #[arg(long, env = "ARCO_COMPACTOR_INTERVAL_SECS", default_value = "60")]
        interval_secs: u64,

        /// Maximum time without successful compaction before unhealthy (seconds).
        #[arg(
            long,
            env = "ARCO_COMPACTOR_UNHEALTHY_THRESHOLD_SECS",
            default_value = "300"
        )]
        unhealthy_threshold_secs: u64,

        #[arg(
            long,
            env = "ARCO_COMPACTOR_URL",
            hide_env_values = true,
            value_parser = clap::builder::StringValueParser::new().map(Redacted::new),
            help = "Base URL for this compactor (used for /internal/notify)."
        )]
        compactor_url: Option<Redacted<String>>,

        #[arg(
            long,
            env = "ARCO_COMPACTOR_AUDIENCE",
            help = "Override audience for compactor identity tokens."
        )]
        compactor_audience: Option<String>,

        #[arg(
            long,
            env = "ARCO_COMPACTOR_ID_TOKEN",
            hide_env_values = true,
            value_parser = clap::builder::StringValueParser::new().map(Redacted::new),
            help = "Precomputed identity token for compactor invocation."
        )]
        compactor_id_token: Option<Redacted<String>>,

        #[arg(
            long,
            env = "ARCO_ANTI_ENTROPY_MAX_OBJECTS_PER_RUN",
            default_value = "1000",
            help = "Maximum objects to list per auto anti-entropy run."
        )]
        anti_entropy_max_objects_per_run: usize,

        #[arg(
            long,
            env = "ARCO_ANTI_ENTROPY_REPROCESS_BATCH_SIZE",
            default_value = "100",
            help = "Maximum paths per auto anti-entropy reprocessing request."
        )]
        anti_entropy_reprocess_batch_size: usize,

        #[arg(
            long,
            env = "ARCO_ANTI_ENTROPY_REPROCESS_TIMEOUT_SECS",
            default_value = "30",
            help = "HTTP timeout for auto anti-entropy reprocessing requests (seconds)."
        )]
        anti_entropy_reprocess_timeout_secs: u64,

        #[arg(
            long,
            env = "ARCO_METRICS_SECRET",
            hide_env_values = true,
            value_parser = clap::builder::StringValueParser::new().map(Redacted::new),
            help = "Optional shared secret for /metrics endpoint. Non-empty (trimmed) values enable the gate; requests must include X-Metrics-Secret or Authorization: Bearer header."
        )]
        metrics_secret: Option<Redacted<String>>,
    },

    /// Probe the local `/health` (or `/ready`) endpoint; exit 0 when it
    /// answers 2xx, 1 otherwise. Needs no tenant, storage or auth settings.
    Healthcheck {
        /// Probe `/ready` instead of `/health`.
        #[arg(long)]
        ready: bool,

        /// Local port to probe. Defaults to `ARCO_COMPACTOR_PORT`, then 8081.
        #[arg(long, conflicts_with = "addr")]
        port: Option<u16>,

        /// Probe this `HOST:PORT` instead of `127.0.0.1:<port>`.
        #[arg(long)]
        addr: Option<String>,

        /// Timeout for the whole probe, in seconds.
        #[arg(
            long,
            default_value = "3",
            value_parser = clap::value_parser!(u64).range(1..=60)
        )]
        timeout_secs: u64,
    },

    /// Run a single compaction pass.
    Compact {
        /// Tenant ID to compact.
        #[arg(long, conflicts_with = "all")]
        tenant: Option<String>,

        /// Compact all tenants.
        #[arg(long, conflicts_with = "tenant")]
        all: bool,

        /// Perform a dry run without making changes.
        #[arg(long)]
        dry_run: bool,

        /// Minimum events before compaction (default: 1000).
        #[arg(long, default_value = "1000")]
        min_events: usize,
    },

    /// Run a single anti-entropy pass.
    AntiEntropy {
        /// Domain to scan (e.g., "catalog", "lineage").
        #[arg(long, default_value = "executions")]
        domain: String,

        /// Maximum objects to scan per run.
        #[arg(long, default_value = "1000")]
        max_objects_per_run: usize,

        #[arg(
            long,
            env = "ARCO_COMPACTOR_URL",
            hide_env_values = true,
            value_parser = clap::builder::StringValueParser::new().map(Redacted::new),
            help = "Base URL for the compactor service (used for /internal/notify)."
        )]
        compactor_url: Option<Redacted<String>>,

        #[arg(
            long,
            env = "ARCO_COMPACTOR_AUDIENCE",
            help = "Override audience for compactor identity tokens."
        )]
        compactor_audience: Option<String>,

        #[arg(
            long,
            env = "ARCO_COMPACTOR_ID_TOKEN",
            hide_env_values = true,
            value_parser = clap::builder::StringValueParser::new().map(Redacted::new),
            help = "Precomputed identity token for compactor invocation."
        )]
        compactor_id_token: Option<Redacted<String>>,

        #[arg(
            long,
            env = "ARCO_ANTI_ENTROPY_REPROCESS_BATCH_SIZE",
            help = "Maximum paths per reprocessing request."
        )]
        reprocess_batch_size: Option<usize>,

        #[arg(
            long,
            env = "ARCO_ANTI_ENTROPY_REPROCESS_TIMEOUT_SECS",
            help = "HTTP timeout for reprocessing requests in seconds."
        )]
        reprocess_timeout_secs: Option<u64>,
    },
}

// ============================================================================
// Scoped Configuration (Single-Tenant Mode)
// ============================================================================

/// Scoped configuration for single-tenant compactor instances.
struct ScopedConfig {
    tenant_id: String,
    workspace_id: String,
    storage_bucket: String,
}

impl ScopedConfig {
    fn from_args(args: &Args) -> Result<Self> {
        let tenant_id = args
            .tenant_id
            .clone()
            .ok_or_else(|| anyhow!("missing ARCO_TENANT_ID (required for service mode)"))?;
        let workspace_id = args
            .workspace_id
            .clone()
            .ok_or_else(|| anyhow!("missing ARCO_WORKSPACE_ID (required for service mode)"))?;
        let storage_bucket = args
            .storage_bucket
            .clone()
            .ok_or_else(|| anyhow!("missing ARCO_STORAGE_BUCKET (required for service mode)"))?;

        Ok(Self {
            tenant_id,
            workspace_id,
            storage_bucket,
        })
    }

    fn scoped_storage(&self) -> Result<ScopedStorage> {
        let backend = from_bucket(&self.storage_bucket)?;
        ScopedStorage::new(backend, &self.tenant_id, &self.workspace_id)
            .map_err(anyhow::Error::from)
    }
}

// ============================================================================
// Health State
// ============================================================================

/// Shared state for tracking compaction health.
#[derive(Debug)]
struct CompactorState {
    /// Whether the service is ready to accept work.
    ready: AtomicBool,
    /// Unix timestamp of last successful compaction.
    last_successful_compaction_ts: AtomicU64,
    /// Total successful compaction cycles.
    successful_compactions: AtomicU64,
    /// Total failed compaction cycles.
    failed_compactions: AtomicU64,
    /// Whether a compaction cycle is currently running.
    compaction_in_progress: AtomicBool,
    /// Serializes compaction cycles to avoid concurrent runs.
    compaction_lock: Mutex<()>,
    /// Threshold (seconds) before marking unhealthy.
    unhealthy_threshold_secs: u64,
}

impl CompactorState {
    fn new(unhealthy_threshold_secs: u64) -> Self {
        Self {
            ready: AtomicBool::new(false),
            last_successful_compaction_ts: AtomicU64::new(0),
            successful_compactions: AtomicU64::new(0),
            failed_compactions: AtomicU64::new(0),
            compaction_in_progress: AtomicBool::new(false),
            compaction_lock: Mutex::new(()),
            unhealthy_threshold_secs,
        }
    }

    fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    fn record_success(&self) {
        let now: u64 = Utc::now().timestamp().try_into().unwrap_or_default();
        self.last_successful_compaction_ts
            .store(now, Ordering::Release);
        self.successful_compactions.fetch_add(1, Ordering::Relaxed);
    }

    fn record_failure(&self) {
        self.failed_compactions.fetch_add(1, Ordering::Relaxed);
    }

    fn is_healthy(&self) -> bool {
        if !self.ready.load(Ordering::Acquire) {
            return false;
        }

        if self.successful_compactions.load(Ordering::Acquire) == 0 {
            // HARD GATE: we are not healthy until we've completed at least one
            // successful compaction cycle. This prevents serving traffic against a
            // potentially stale/uninitialized snapshot state.
            return false;
        }

        let last = self.last_successful_compaction_ts.load(Ordering::Acquire);
        if last == 0 {
            return false;
        }

        let now: u64 = Utc::now().timestamp().try_into().unwrap_or_default();
        let elapsed = now.saturating_sub(last);
        elapsed < self.unhealthy_threshold_secs
    }

    fn last_successful_compaction(&self) -> Option<DateTime<Utc>> {
        let ts = self.last_successful_compaction_ts.load(Ordering::Acquire);
        if ts == 0 {
            None
        } else {
            let ts = i64::try_from(ts).ok()?;
            DateTime::from_timestamp(ts, 0)
        }
    }
}

/// Shared state for HTTP handlers (health + sync compaction).
#[derive(Clone)]
struct ServiceState {
    compactor: Arc<CompactorState>,
    storage: ScopedStorage,
    tenant_id: String,
    workspace_id: String,
    notification_consumer: Arc<Mutex<NotificationConsumer>>,
    auto_anti_entropy: AutoAntiEntropyConfig,
    repair_automation: RepairAutomationConfig,
    repair_backlog: Arc<Mutex<RepairBacklogTracker>>,
    /// Owns the background loops and on-demand cycles.
    lifecycle: Lifecycle,
}

#[derive(Clone)]
struct AutoAntiEntropyConfig {
    compactor_url: Redacted<String>,
    compactor_audience: Option<String>,
    compactor_id_token: Option<Redacted<String>>,
    max_objects_per_run: usize,
    reprocess_batch_size: usize,
    reprocess_timeout_secs: u64,
}

#[derive(Clone)]
struct InternalAuthState {
    verifier: Arc<InternalOidcVerifier>,
    enforce: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NotifyRequest {
    event_paths: Vec<String>,
    #[serde(default)]
    flush: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReconcileRequest {
    domain: String,
    #[serde(default)]
    repair: bool,
    #[serde(default)]
    repair_scope: Option<RepairScope>,
}

impl ReconcileRequest {
    fn effective_repair_scope(&self) -> RepairScope {
        self.repair_scope.unwrap_or(RepairScope::Full)
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReconcileResponse {
    report: ReconciliationReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    repair_result: Option<RepairResult>,
}

fn build_internal_auth() -> Result<Arc<InternalAuthState>> {
    let config = InternalOidcConfig::from_env().map_err(|e| anyhow!(e.to_string()))?;
    build_internal_auth_from_config(config)
}

fn build_internal_auth_from_config(
    config: Option<InternalOidcConfig>,
) -> Result<Arc<InternalAuthState>> {
    let config = config.ok_or_else(|| {
        anyhow!(
            "internal auth is required for compactor mutation routes; configure ARCO_INTERNAL_AUTH_ISSUER, ARCO_INTERNAL_AUTH_AUDIENCE, and an allowed principal"
        )
    })?;
    if !config.enforce {
        return Err(anyhow!(
            "compactor internal auth must enforce failures; set ARCO_INTERNAL_AUTH_ENFORCE=true"
        ));
    }

    let enforce = config.enforce;
    let verifier = InternalOidcVerifier::new(config).map_err(|e| anyhow!(e.to_string()))?;
    Ok(Arc::new(InternalAuthState {
        verifier: Arc::new(verifier),
        enforce,
    }))
}

async fn internal_auth_middleware(
    State(state): State<Arc<InternalAuthState>>,
    request: axum::http::Request<Body>,
    next: Next,
) -> Response {
    match state.verifier.verify_headers(request.headers()).await {
        Ok(_) => next.run(request).await,
        Err(err) => {
            if state.enforce {
                let message = match err {
                    InternalOidcError::MissingBearerToken => "missing bearer token".to_string(),
                    InternalOidcError::InvalidToken(reason) => format!("invalid token: {reason}"),
                    InternalOidcError::PrincipalNotAllowlisted => {
                        "principal not allowlisted".to_string()
                    }
                    InternalOidcError::JwksRefresh(reason) => {
                        format!("jwks refresh failed: {reason}")
                    }
                };
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({ "error": message })),
                )
                    .into_response();
            }

            tracing::warn!(error = %err, "internal auth check failed in report-only mode");
            next.run(request).await
        }
    }
}

// ============================================================================
// Health Endpoints
// ============================================================================

/// Health check response.
#[derive(Debug, Serialize)]
struct HealthResponse {
    status: String,
}

/// Readiness check response.
#[derive(Debug, Serialize)]
struct ReadyResponse {
    ready: bool,
    healthy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_successful_compaction: Option<String>,
    successful_compactions: u64,
    failed_compactions: u64,
    compaction_in_progress: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

/// GET /health - Shallow liveness check.
async fn health() -> impl IntoResponse {
    Json(HealthResponse {
        status: "ok".to_string(),
    })
}

/// GET /ready - Readiness check with compaction health.
async fn ready(State(state): State<Arc<ServiceState>>) -> impl IntoResponse {
    let ready = state.compactor.ready.load(Ordering::Acquire);
    let healthy = state.compactor.is_healthy();
    let last_successful = state.compactor.last_successful_compaction();
    let successful_compactions = state
        .compactor
        .successful_compactions
        .load(Ordering::Relaxed);
    let failed_compactions = state.compactor.failed_compactions.load(Ordering::Relaxed);
    let compaction_in_progress = state
        .compactor
        .compaction_in_progress
        .load(Ordering::Acquire);

    let message = if !ready {
        Some("Service starting up".to_string())
    } else if successful_compactions == 0 {
        Some("Waiting for first successful compaction".to_string())
    } else if !healthy {
        Some(format!(
            "No successful compaction in {} seconds",
            state.compactor.unhealthy_threshold_secs
        ))
    } else {
        None
    };

    let status = if ready && healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (
        status,
        Json(ReadyResponse {
            ready,
            healthy,
            last_successful_compaction: last_successful.map(|dt| dt.to_rfc3339()),
            successful_compactions,
            failed_compactions,
            compaction_in_progress,
            message,
        }),
    )
}

/// POST /internal/anti-entropy - Trigger an anti-entropy pass (Gate 5).
///
/// This endpoint runs a bounded anti-entropy scan to detect missed events.
/// It lists ledger objects (the ONLY component that lists!) and compares
/// to the compaction watermark.
///
/// Returns:
/// - `200 OK` with scan results
/// - `409 Conflict` if anti-entropy is already running
/// - `501 Not Implemented` if anti-entropy is not yet wired
/// - `500 Internal Server Error` on failure
async fn anti_entropy_handler(
    State(state): State<Arc<ServiceState>>,
    Json(request): Json<anti_entropy::AntiEntropyConfig>,
) -> impl IntoResponse {
    // Check if anti-entropy is already running
    if state
        .compactor
        .compaction_in_progress
        .load(Ordering::Acquire)
    {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": "busy",
                "message": "Compaction or anti-entropy is already in progress"
            })),
        );
    }

    let Ok(compaction_guard) = state.compactor.compaction_lock.try_lock() else {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": "busy",
                "message": "Compaction or anti-entropy is already in progress"
            })),
        );
    };

    if state
        .compactor
        .compaction_in_progress
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": "busy",
                "message": "Compaction or anti-entropy is already in progress"
            })),
        );
    }

    let mut job = anti_entropy::AntiEntropyJob::new(state.storage.clone(), request);
    let response = match job.run_pass().await {
        Ok(result) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "status": "completed",
                "objects_scanned": result.objects_scanned,
                "missed_events": result.missed_events,
                "scan_complete": result.scan_complete,
                "duration_ms": result.duration_ms
            })),
        ),
        Err(anti_entropy::AntiEntropyError::NotImplemented { message }) => (
            StatusCode::NOT_IMPLEMENTED,
            Json(serde_json::json!({
                "error": "not_implemented",
                "message": message
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "error": "anti_entropy_failed",
                "message": e.to_string()
            })),
        ),
    };

    state
        .compactor
        .compaction_in_progress
        .store(false, Ordering::Release);
    drop(compaction_guard);

    response
}

async fn notify_handler(
    State(state): State<Arc<ServiceState>>,
    Json(request): Json<NotifyRequest>,
) -> impl IntoResponse {
    if request.event_paths.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "invalid_request",
                "message": "event_paths must not be empty"
            })),
        );
    }

    let mut consumer = state.notification_consumer.lock().await;
    let mut should_flush = request.flush;
    let mut notifications = Vec::with_capacity(request.event_paths.len());

    for path in request.event_paths {
        let notification = match EventNotification::from_path(
            path,
            state.tenant_id.clone(),
            state.workspace_id.clone(),
        ) {
            Ok(notification) => notification,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": "invalid_path",
                        "message": err.to_string()
                    })),
                );
            }
        };

        if !consumer.accepts_domain(&notification.domain) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "unsupported_domain",
                    "message": format!("domain '{}' is not configured", notification.domain)
                })),
            );
        }

        notifications.push(notification);
    }

    for notification in notifications {
        if consumer.add_event(notification) {
            should_flush = true;
        }
    }

    if should_flush {
        match consumer.flush().await {
            Ok(result) => {
                let has_errors = result
                    .domain_results
                    .values()
                    .any(|domain_result| domain_result.error.is_some());
                if has_errors {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({
                            "error": "processing_error",
                            "result": result
                        })),
                    );
                }
                (StatusCode::OK, Json(serde_json::json!(result)))
            }
            Err(err) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "error": "processing_error",
                    "message": err.to_string()
                })),
            ),
        }
    } else {
        (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "status": "queued",
                "pending": consumer.pending_count()
            })),
        )
    }
}

/// POST /internal/sync-compact - Synchronous compaction for Tier-1 DDL (ADR-018).
///
/// This endpoint is called by API while holding a distributed lock.
/// It processes explicit event paths (no listing) and publishes the manifest.
///
/// Returns:
/// - `200 OK` with manifest version on success
/// - `400 Bad Request` if request is invalid
/// - `409 Conflict` if fencing token is stale
/// - `501 Not Implemented` if sync compaction is not yet wired
/// - `500 Internal Server Error` on processing failure
async fn sync_compact_handler(
    State(state): State<Arc<ServiceState>>,
    Json(request): Json<sync_compact::SyncCompactRequest>,
) -> impl IntoResponse {
    let handler = sync_compact::SyncCompactHandler::new(state.storage.clone());

    match handler.handle(request).await {
        Ok(response) => (StatusCode::OK, Json(serde_json::json!(response))),
        Err(sync_compact::SyncCompactError::StaleFencingToken { .. }) => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": "stale_fencing_token",
                "message": "Fencing token does not match current lock holder"
            })),
        ),
        Err(sync_compact::SyncCompactError::UnsupportedDomain { domain }) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "unsupported_domain",
                "message": format!("Domain '{}' is not supported for sync compaction", domain)
            })),
        ),
        Err(sync_compact::SyncCompactError::Validation { message }) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "validation_error",
                "message": message
            })),
        ),
        Err(sync_compact::SyncCompactError::NotImplemented { domain, message }) => (
            StatusCode::NOT_IMPLEMENTED,
            Json(serde_json::json!({
                "error": "not_implemented",
                "domain": domain,
                "message": message
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "error": "processing_error",
                "message": e.to_string()
            })),
        ),
    }
}

async fn reconcile_handler(
    State(state): State<Arc<ServiceState>>,
    Json(request): Json<ReconcileRequest>,
) -> impl IntoResponse {
    let domain = match parse_catalog_domain(&request.domain) {
        Ok(domain) => domain,
        Err(message) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "invalid_domain",
                    "message": message,
                })),
            )
                .into_response();
        }
    };

    let reconciler = Reconciler::new(state.storage.clone());
    match reconciler.check(domain).await {
        Ok(report) => {
            let repair_result = if request.repair {
                match reconciler
                    .repair_with_scope(&report, request.effective_repair_scope())
                    .await
                {
                    Ok(result) => Some(result),
                    Err(error) => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({
                                "error": "repair_error",
                                "message": error.to_string(),
                            })),
                        )
                            .into_response();
                    }
                }
            } else {
                None
            };

            (
                StatusCode::OK,
                Json(serde_json::json!(ReconcileResponse {
                    report,
                    repair_result,
                })),
            )
                .into_response()
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "error": "reconcile_error",
                "message": error.to_string(),
            })),
        )
            .into_response(),
    }
}

/// POST /compact - Trigger a compaction cycle on-demand.
///
/// Returns:
/// - `202 Accepted` if a new compaction cycle was started
/// - `409 Conflict` if a compaction cycle is already in progress
async fn compact(State(state): State<Arc<ServiceState>>) -> impl IntoResponse {
    if state.lifecycle.shutdown().is_triggered() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "status": "shutting_down",
                "message": "Compactor is shutting down"
            })),
        );
    }
    if state
        .compactor
        .compaction_in_progress
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "status": "already_running",
                "message": "Compaction is already in progress"
            })),
        );
    }

    // Tracked by the lifecycle: the drain joins the accepted cycle directly,
    // and it runs even if shutdown begins while it waits for the lock.
    let state_clone = Arc::clone(&state);
    drop(state.lifecycle.spawn_background(async move {
        run_compaction_cycle_guarded(&state_clone, CycleOrigin::OnDemand).await;
    }));

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "status": "started",
            "message": "Compaction triggered"
        })),
    )
}

// Compaction Loop
// ============================================================================

/// Runs the compaction loop in service mode.
///
/// Once `shutdown` fires the loop starts no new cycle, not even one whose tick
/// already fired and is waiting for the compaction lock; a cycle already
/// running completes first. The drain joins the loop; the process-level
/// deadline bounds a cycle that outlives it.
async fn run_compaction_loop(state: Arc<ServiceState>, interval: Duration, shutdown: Shutdown) {
    let mut interval_timer = tokio::time::interval(interval);

    // Mark as ready after first tick (startup complete).
    //
    // Note: the first `tick()` completes immediately to align the interval.
    interval_timer.tick().await;
    state.compactor.mark_ready();
    tracing::info!("Compactor ready, starting compaction loop");

    // Run a compaction cycle immediately on startup so readiness can become healthy
    // without waiting a full interval.
    run_compaction_cycle_guarded(&state, CycleOrigin::Periodic(&shutdown)).await;

    while next_tick_or_shutdown(&mut interval_timer, &shutdown, "compaction").await {
        tracing::info!("Starting compaction cycle");

        run_compaction_cycle_guarded(&state, CycleOrigin::Periodic(&shutdown)).await;
    }
}

/// Who asked for a compaction cycle.
#[derive(Clone, Copy)]
enum CycleOrigin<'a> {
    /// The periodic loop. It never starts a cycle once shutdown has fired,
    /// even when its tick won the race and it was waiting for the lock.
    Periodic(&'a Shutdown),
    /// A `POST /compact` that was answered 202. It always runs, so the
    /// accepted request is honoured, and the drain joins it.
    OnDemand,
}

/// Waits for the next interval tick; returns `false` (and logs) once
/// `shutdown` fires.
async fn next_tick_or_shutdown(
    interval: &mut tokio::time::Interval,
    shutdown: &Shutdown,
    loop_name: &'static str,
) -> bool {
    // Shutdown first: a tick that is ready at the same time must not start
    // another cycle.
    let ticked = tokio::select! {
        biased;
        () = shutdown.wait() => false,
        _ = interval.tick() => true,
    };
    if !ticked {
        tracing::info!(loop_name, "background loop stopped for shutdown");
    }
    ticked
}

/// Takes the compaction lock for a cycle, or returns `None` for a periodic
/// cycle once shutdown has begun.
async fn acquire_cycle_lock<'s>(
    state: &'s ServiceState,
    origin: CycleOrigin<'_>,
) -> Option<tokio::sync::MutexGuard<'s, ()>> {
    let CycleOrigin::Periodic(shutdown) = origin else {
        return Some(state.compactor.compaction_lock.lock().await);
    };
    // Shutdown first, and re-checked once the lock is held: a lock released
    // at the same moment as the signal must not start a fresh cycle during
    // the drain.
    let guard = tokio::select! {
        biased;
        () = shutdown.wait() => None,
        guard = state.compactor.compaction_lock.lock() => Some(guard),
    };
    let guard = guard.filter(|_| !shutdown.is_triggered());
    if guard.is_none() {
        tracing::info!("periodic compaction cycle skipped: shutdown has begun");
    }
    guard
}

/// Runs one compaction cycle under the compaction lock. Returns `false` when
/// a periodic cycle was skipped because shutdown began first.
async fn run_compaction_cycle_guarded(state: &Arc<ServiceState>, origin: CycleOrigin<'_>) -> bool {
    let Some(_guard) = acquire_cycle_lock(state, origin).await else {
        return false;
    };

    // If this cycle was started by the periodic loop, `compaction_in_progress` may be false.
    // If it was started by `/compact`, it is already true. Either way, ensure it's true while
    // work is running and reset it at the end.
    state
        .compactor
        .compaction_in_progress
        .store(true, Ordering::Release);

    match run_compaction_cycle(state).await {
        Ok(()) => {
            state.compactor.record_success();
            tracing::info!("Compaction cycle completed successfully");
        }
        Err(e) => {
            state.compactor.record_failure();
            metrics::record_compaction_error("all");
            tracing::error!(error = %e, "Compaction cycle failed");
        }
    }

    state
        .compactor
        .compaction_in_progress
        .store(false, Ordering::Release);
    true
}

/// Runs a single compaction cycle.
async fn run_compaction_cycle(state: &Arc<ServiceState>) -> Result<()> {
    let mut consumer = state.notification_consumer.lock().await;
    if consumer.pending_count() == 0 {
        drop(consumer);
        run_auto_anti_entropy(state).await?;
        return Ok(());
    }
    if !consumer.should_flush() {
        return Ok(());
    }

    let result = consumer.flush().await?;
    drop(consumer);
    let mut has_errors = false;

    for (domain, domain_result) in &result.domain_results {
        if domain_result.error.is_some() {
            metrics::record_compaction_error(domain);
            has_errors = true;
        }
    }

    if has_errors {
        return Err(anyhow!("compaction cycle completed with errors"));
    }

    Ok(())
}

async fn run_auto_anti_entropy(state: &Arc<ServiceState>) -> Result<()> {
    if state.auto_anti_entropy.max_objects_per_run == 0 {
        return Ok(());
    }

    for domain in AUTO_ANTI_ENTROPY_DOMAINS {
        let default_config = anti_entropy::AntiEntropyConfig::default();
        let config = anti_entropy::AntiEntropyConfig {
            domain: domain.as_str().to_string(),
            tenant_id: state.tenant_id.clone(),
            workspace_id: state.workspace_id.clone(),
            max_objects_per_run: state.auto_anti_entropy.max_objects_per_run,
            compactor_url: Some(state.auto_anti_entropy.compactor_url.clone()),
            compactor_audience: state.auto_anti_entropy.compactor_audience.clone(),
            compactor_id_token: state.auto_anti_entropy.compactor_id_token.clone(),
            reprocess_batch_size: state.auto_anti_entropy.reprocess_batch_size,
            reprocess_timeout_secs: state.auto_anti_entropy.reprocess_timeout_secs,
            ..default_config
        };

        let mut job = anti_entropy::AntiEntropyJob::new(state.storage.clone(), config);
        let result = job
            .run_pass()
            .await
            .map_err(|err| anyhow!("auto anti-entropy failed for {}: {err}", domain.as_str()))?;

        tracing::info!(
            domain = domain.as_str(),
            objects_scanned = result.objects_scanned,
            missed_events = result.missed_events,
            scan_complete = result.scan_complete,
            "auto anti-entropy pass completed"
        );
    }

    Ok(())
}

const fn repair_scope_as_str(scope: RepairScope) -> &'static str {
    match scope {
        RepairScope::CurrentHeadOnly => "current_head_only",
        RepairScope::Full => "full",
    }
}

const fn repair_scope_allows_issue(scope: RepairScope, issue_type: IssueType) -> bool {
    match scope {
        RepairScope::CurrentHeadOnly => matches!(
            issue_type,
            IssueType::MissingCurrentHeadLegacyMirror
                | IssueType::StaleCurrentHeadLegacyMirror
                | IssueType::MissingCurrentHeadCommitRecord
        ),
        RepairScope::Full => true,
    }
}

fn repairable_issue_count(report: &ReconciliationReport, scope: RepairScope) -> u64 {
    u64::try_from(
        report
            .issues
            .iter()
            .filter(|issue| issue.repairable && repair_scope_allows_issue(scope, issue.issue_type))
            .count(),
    )
    .unwrap_or(u64::MAX)
}

fn repair_backlog_fingerprint(report: &ReconciliationReport, scope: RepairScope) -> Option<String> {
    let mut items: Vec<String> = report
        .issues
        .iter()
        .filter(|issue| issue.repairable && repair_scope_allows_issue(scope, issue.issue_type))
        .map(|issue| format!("{}:{}", issue.issue_type.as_str(), issue.path))
        .collect();
    if items.is_empty() {
        None
    } else {
        items.sort();
        Some(items.join("|"))
    }
}

async fn update_repair_backlog_metrics(
    state: &Arc<ServiceState>,
    domain: CatalogDomain,
    report: &ReconciliationReport,
    mode: &str,
    scope: RepairScope,
) {
    let findings = repairable_issue_count(report, scope);
    let fingerprint = repair_backlog_fingerprint(report, scope);
    let scope_label = repair_scope_as_str(scope);
    let mut tracker = state.repair_backlog.lock().await;
    let entry = tracker.domains.entry(domain).or_default();
    let snapshot = entry.update(findings, fingerprint, Utc::now());
    drop(tracker);
    if snapshot.repeated_finding {
        arco_catalog::metrics::record_repair_repeat(
            domain,
            &state.tenant_id,
            &state.workspace_id,
            mode,
            scope_label,
        );
    }

    arco_catalog::metrics::set_repair_backlog(
        domain,
        &state.tenant_id,
        &state.workspace_id,
        mode,
        scope_label,
        snapshot.count,
        snapshot.age_seconds,
    );
}

async fn refresh_repair_backlog_metrics(
    state: &Arc<ServiceState>,
    domain: CatalogDomain,
    mode: &str,
    scope: RepairScope,
) {
    let scope_label = repair_scope_as_str(scope);
    let Some(snapshot) = ({
        let tracker = state.repair_backlog.lock().await;
        tracker
            .domains
            .get(&domain)
            .and_then(|entry| entry.refresh(Utc::now()))
    }) else {
        return;
    };

    arco_catalog::metrics::set_repair_backlog(
        domain,
        &state.tenant_id,
        &state.workspace_id,
        mode,
        scope_label,
        snapshot.count,
        snapshot.age_seconds,
    );
}

#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn run_repair_automation_once(state: &Arc<ServiceState>) {
    if state.repair_automation.mode == RepairAutomationMode::Disabled {
        return;
    }

    let mode = state.repair_automation.mode.as_str();
    let scope = repair_scope_as_str(state.repair_automation.scope);

    let Ok(_guard) = state.compactor.compaction_lock.try_lock() else {
        for domain in &state.repair_automation.domains {
            refresh_repair_backlog_metrics(state, *domain, mode, state.repair_automation.scope)
                .await;
            arco_catalog::metrics::record_repair_automation_run(*domain, mode, scope, "busy");
        }
        tracing::info!("skipping automated repair pass because the compactor lock is busy");
        return;
    };

    for domain in &state.repair_automation.domains {
        let start = Instant::now();
        let reconciler = Reconciler::new(state.storage.clone());

        let report = match reconciler.check(*domain).await {
            Ok(report) => report,
            Err(error) => {
                arco_catalog::metrics::record_repair_automation_run(
                    *domain,
                    mode,
                    scope,
                    "check_failed",
                );
                tracing::error!(
                    domain = domain.as_str(),
                    error = %error,
                    "automated repair check failed"
                );
                continue;
            }
        };

        let findings = repairable_issue_count(&report, state.repair_automation.scope);
        arco_catalog::metrics::record_repair_automation_findings(*domain, mode, scope, findings);

        let status = match state.repair_automation.mode {
            RepairAutomationMode::DryRun => {
                update_repair_backlog_metrics(
                    state,
                    *domain,
                    &report,
                    mode,
                    state.repair_automation.scope,
                )
                .await;
                if findings > 0 {
                    "repair_needed"
                } else {
                    "clean"
                }
            }
            RepairAutomationMode::Enforce => {
                if findings == 0 {
                    update_repair_backlog_metrics(
                        state,
                        *domain,
                        &report,
                        mode,
                        state.repair_automation.scope,
                    )
                    .await;
                    "clean"
                } else {
                    match reconciler
                        .repair_with_scope(&report, state.repair_automation.scope)
                        .await
                    {
                        Ok(_) => match reconciler.check(*domain).await {
                            Ok(post_report) => {
                                let remaining = repairable_issue_count(
                                    &post_report,
                                    state.repair_automation.scope,
                                );
                                update_repair_backlog_metrics(
                                    state,
                                    *domain,
                                    &post_report,
                                    mode,
                                    state.repair_automation.scope,
                                )
                                .await;
                                if remaining > 0 {
                                    "repair_needed"
                                } else {
                                    "repaired"
                                }
                            }
                            Err(error) => {
                                arco_catalog::metrics::record_repair_automation_run(
                                    *domain,
                                    mode,
                                    scope,
                                    "recheck_failed",
                                );
                                tracing::error!(
                                    domain = domain.as_str(),
                                    error = %error,
                                    "automated repair recheck failed"
                                );
                                continue;
                            }
                        },
                        Err(error) => {
                            update_repair_backlog_metrics(
                                state,
                                *domain,
                                &report,
                                mode,
                                state.repair_automation.scope,
                            )
                            .await;
                            tracing::error!(
                                domain = domain.as_str(),
                                error = %error,
                                "automated repair enforcement failed"
                            );
                            "repair_failed"
                        }
                    }
                }
            }
            RepairAutomationMode::Disabled => continue,
        };

        arco_catalog::metrics::record_repair_completion_latency(
            *domain,
            mode,
            scope,
            start.elapsed().as_secs_f64(),
        );
        arco_catalog::metrics::record_repair_automation_run(*domain, mode, scope, status);
    }
}

async fn run_repair_automation_loop(state: Arc<ServiceState>, shutdown: Shutdown) {
    if state.repair_automation.mode == RepairAutomationMode::Disabled {
        return;
    }

    let interval_secs = state.repair_automation.interval.as_secs();
    let domains: Vec<&str> = state
        .repair_automation
        .domains
        .iter()
        .map(CatalogDomain::as_str)
        .collect();
    tracing::info!(
        mode = state.repair_automation.mode.as_str(),
        scope = repair_scope_as_str(state.repair_automation.scope),
        interval_secs,
        domains = ?domains,
        "catalog repair automation enabled"
    );

    let mut interval_timer = tokio::time::interval(state.repair_automation.interval);
    interval_timer.tick().await;

    while next_tick_or_shutdown(&mut interval_timer, &shutdown, "repair_automation").await {
        run_repair_automation_once(&state).await;
    }
}

// ============================================================================
// Main Entry Point
// ============================================================================

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<ExitCode> {
    let args = Args::parse();
    if let Commands::Healthcheck {
        ready,
        port,
        ref addr,
        timeout_secs,
    } = args.command
    {
        let addr = match (addr, port) {
            (Some(addr), _) => addr.clone(),
            (None, Some(port)) => format!("127.0.0.1:{port}"),
            (None, None) => match healthcheck_default_port() {
                Ok(port) => format!("127.0.0.1:{port}"),
                Err(error) => {
                    use std::io::Write as _;
                    let _ = writeln!(
                        std::io::stderr().lock(),
                        "arco-compactor healthcheck: {error}"
                    );
                    return Ok(ExitCode::from(USAGE_ERROR_EXIT_CODE));
                }
            },
        };
        let probe = HealthcheckArgs {
            addr,
            target: if ready {
                ProbeTarget::Ready
            } else {
                ProbeTarget::Health
            },
            timeout: Duration::from_secs(timeout_secs),
        };
        return Ok(ExitCode::from(run_healthcheck(&probe).await));
    }

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into()),
        )
        .json()
        .init();
    arco_catalog::retention_coordination::log_readable_versions();

    let scoped = ScopedConfig::from_args(&args)?;

    match args.command {
        Commands::Serve {
            port,
            interval_secs,
            unhealthy_threshold_secs,
            compactor_url,
            compactor_audience,
            compactor_id_token,
            anti_entropy_max_objects_per_run,
            anti_entropy_reprocess_batch_size,
            anti_entropy_reprocess_timeout_secs,
            metrics_secret,
        } => {
            // Validate the lifecycle settings first and install the signal
            // handlers; then arm the process exit (binary boundary) so this
            // arm ends through `finish`, and exactly one path exits.
            let lifecycle = Lifecycle::from_env()?;
            lifecycle.install_signal_handlers()?;
            let exit = lifecycle.arm_process_exit()?;
            let served: Result<()> = async {
                let shutdown = lifecycle.shutdown().clone();
                let scoped_storage = scoped.scoped_storage()?;
                let metrics_secret = normalize_metrics_secret(metrics_secret);
                let internal_auth = build_internal_auth()?;
                let repair_automation = RepairAutomationConfig::from_env()?;

                // Initialize metrics before starting
                metrics::init_metrics();
                arco_catalog::metrics::register_metrics();

                tracing::info!(
                    port = port,
                    interval_secs = interval_secs,
                    unhealthy_threshold_secs = unhealthy_threshold_secs,
                    tenant_id = %scoped.tenant_id,
                    workspace_id = %scoped.workspace_id,
                    "Starting compactor service"
                );

                let compactor_state = Arc::new(CompactorState::new(unhealthy_threshold_secs));
                let mut notification_config = NotificationConsumerConfig::default();
                for domain in ["catalog", "lineage", "executions"] {
                    if !notification_config
                        .domains
                        .iter()
                        .any(|value| value == domain)
                    {
                        notification_config.domains.push(domain.to_string());
                    }
                }
                let notification_consumer =
                    NotificationConsumer::new(scoped_storage.clone(), notification_config);
                let auto_anti_entropy = AutoAntiEntropyConfig {
                    compactor_url: compactor_url
                        .unwrap_or_else(|| format!("http://127.0.0.1:{port}").into()),
                    compactor_audience,
                    compactor_id_token,
                    max_objects_per_run: anti_entropy_max_objects_per_run,
                    reprocess_batch_size: anti_entropy_reprocess_batch_size,
                    reprocess_timeout_secs: anti_entropy_reprocess_timeout_secs,
                };
                let state = Arc::new(ServiceState {
                    compactor: Arc::clone(&compactor_state),
                    storage: scoped_storage,
                    tenant_id: scoped.tenant_id.clone(),
                    workspace_id: scoped.workspace_id.clone(),
                    notification_consumer: Arc::new(Mutex::new(notification_consumer)),
                    auto_anti_entropy,
                    repair_automation: repair_automation.clone(),
                    repair_backlog: Arc::new(Mutex::new(RepairBacklogTracker::default())),
                    lifecycle: lifecycle.clone(),
                });

                // Update compaction lag gauge periodically using last successful compaction as proxy.
                // Owned by the lifecycle and stopped by the shutdown, so it neither outlives nor
                // holds up the drain.
                let lag_state = Arc::clone(&compactor_state);
                let lag_shutdown = shutdown.clone();
                drop(lifecycle.spawn_background(async move {
                    let start = Utc::now();
                    loop {
                        let now = Utc::now();
                        let lag_seconds = lag_state.last_successful_compaction().map_or_else(
                            || (now - start).num_seconds(),
                            |ts| (now - ts).num_seconds(),
                        );
                        let lag_seconds = u64::try_from(lag_seconds.max(0)).unwrap_or(u64::MAX);
                        #[allow(clippy::cast_precision_loss)]
                        let lag_seconds = lag_seconds as f64;

                        for domain in COMPACTION_DOMAINS {
                            metrics::set_compaction_lag(domain, lag_seconds);
                        }

                        tokio::select! {
                            biased;
                            () = lag_shutdown.wait() => break,
                            () = tokio::time::sleep(Duration::from_secs(COMPACTION_LAG_UPDATE_SECS)) => {}
                        }
                    }
                }));

                let router = build_router(Arc::clone(&state), metrics_secret.clone(), internal_auth);

                // Background loops are tracked by the lifecycle: the drain joins
                // them; the process-level deadline bounds a cycle that outlives it.
                let interval = Duration::from_secs(interval_secs);
                drop(lifecycle.spawn_background(run_compaction_loop(
                    Arc::clone(&state),
                    interval,
                    shutdown.clone(),
                )));
                if repair_automation.mode != RepairAutomationMode::Disabled {
                    drop(lifecycle.spawn_background(run_repair_automation_loop(
                        Arc::clone(&state),
                        shutdown.clone(),
                    )));
                }

                // Start HTTP server
                let addr = SocketAddr::from(([0, 0, 0, 0], port));
                let listener = tokio::net::TcpListener::bind(addr).await?;
                tracing::info!(address = %listener.local_addr()?, "Starting health server");
                // The operations listener keeps answering (`/ready` 503) until the
                // process exits.
                let _ops = lifecycle.bind_ops_listener().await?.map(|ops_listener| {
                    let ops_router =
                        build_ops_router(Arc::clone(&state), metrics_secret, shutdown.clone());
                    AbortOnDrop::new(tokio::spawn(async move {
                        if let Err(error) = axum::serve(ops_listener, ops_router).await {
                            tracing::warn!(error = %error, "operations listener failed");
                        }
                    }))
                });

                let router = router.layer(lifecycle.in_flight("http"));
                let serve = axum::serve(listener, router).with_graceful_shutdown(shutdown.wait());
                lifecycle
                    .run("arco-compactor", async move {
                        serve.await.map_err(anyhow::Error::from)
                    })
                    .await
            }
            .await;
            exit.finish(served)
        }

        Commands::Healthcheck { .. } => {}

        Commands::Compact {
            ref tenant,
            all,
            dry_run,
            min_events,
        } => {
            tracing::info!(
                tenant = ?tenant,
                all = all,
                dry_run = dry_run,
                min_events = min_events,
                "Starting manual compaction"
            );

            let scoped_storage = scoped.scoped_storage()?;

            if dry_run {
                tracing::info!("Dry run mode - no changes will be made");
                return Ok(ExitCode::SUCCESS);
            }

            let compactor = Compactor::new(scoped_storage);
            let result = compactor.compact_domain(CatalogDomain::Executions).await?;

            tracing::info!(
                events_processed = result.events_processed,
                parquet_files_written = result.parquet_files_written,
                new_watermark = result.new_watermark,
                "Compaction complete"
            );
        }

        Commands::AntiEntropy {
            ref domain,
            max_objects_per_run,
            ref compactor_url,
            ref compactor_audience,
            ref compactor_id_token,
            reprocess_batch_size,
            reprocess_timeout_secs,
        } => {
            let scoped_storage = scoped.scoped_storage()?;

            let default_config = anti_entropy::AntiEntropyConfig::default();
            let config = anti_entropy::AntiEntropyConfig {
                domain: domain.clone(),
                tenant_id: scoped.tenant_id.clone(),
                workspace_id: scoped.workspace_id.clone(),
                max_objects_per_run,
                compactor_url: compactor_url.clone(),
                compactor_audience: compactor_audience.clone(),
                compactor_id_token: compactor_id_token.clone(),
                reprocess_batch_size: reprocess_batch_size
                    .unwrap_or(default_config.reprocess_batch_size),
                reprocess_timeout_secs: reprocess_timeout_secs
                    .unwrap_or(default_config.reprocess_timeout_secs),
                ..default_config
            };

            let mut job = anti_entropy::AntiEntropyJob::new(scoped_storage, config);

            let result = job
                .run_pass()
                .await
                .map_err(|err| anyhow!("anti-entropy run failed: {err}"))?;

            tracing::info!(
                objects_scanned = result.objects_scanned,
                missed_events = result.missed_events,
                scan_complete = result.scan_complete,
                "anti-entropy run completed"
            );
        }
    }

    Ok(ExitCode::SUCCESS)
}

/// The `healthcheck` port when neither `--port` nor `--addr` is given.
fn healthcheck_default_port() -> Result<u16> {
    match std::env::var("ARCO_COMPACTOR_PORT") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .trim()
            .parse::<u16>()
            .map_err(|_| anyhow!("ARCO_COMPACTOR_PORT must be a port number, got {raw:?}")),
        _ => Ok(8081),
    }
}

fn normalize_metrics_secret(secret: Option<Redacted<String>>) -> Option<Redacted<String>> {
    secret.and_then(|value| {
        let trimmed = value.expose_str().trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.into())
        }
    })
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let max_len = left.len().max(right.len());
    let mut diff = left.len() ^ right.len();
    for i in 0..max_len {
        let left_byte = *left.get(i).unwrap_or(&0);
        let right_byte = *right.get(i).unwrap_or(&0);
        diff |= (left_byte ^ right_byte) as usize;
    }
    diff == 0
}

fn parse_catalog_domain(raw: &str) -> std::result::Result<CatalogDomain, String> {
    match raw {
        "catalog" | "core" => Ok(CatalogDomain::Catalog),
        "lineage" => Ok(CatalogDomain::Lineage),
        "executions" => Ok(CatalogDomain::Executions),
        "search" | "governance" => Ok(CatalogDomain::Search),
        _ => Err(format!("unsupported catalog reconcile domain: {raw}")),
    }
}

fn build_router(
    state: Arc<ServiceState>,
    metrics_secret: Option<Redacted<String>>,
    internal_auth: Arc<InternalAuthState>,
) -> Router {
    // Build HTTP router
    // Note: /internal/anti-entropy is separate from /internal/sync-compact
    // because they have different IAM requirements:
    // - sync-compact: compactor-fastpath-sa (NO list)
    // - anti-entropy: compactor-antientropy-sa (WITH bucket-level list)
    let mutation_routes = Router::new()
        .route("/compact", post(compact))
        .route("/internal/notify", post(notify_handler))
        .route("/internal/sync-compact", post(sync_compact_handler))
        .route("/internal/reconcile", post(reconcile_handler))
        .route("/internal/anti-entropy", post(anti_entropy_handler))
        .route_layer(middleware::from_fn_with_state(
            internal_auth,
            internal_auth_middleware,
        ));
    if metrics_secret.is_some() {
        tracing::info!(
            "Metrics endpoint protected (accepts X-Metrics-Secret or Authorization: Bearer)"
        );
    }
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", metrics_route(metrics_secret))
        .merge(mutation_routes)
        .with_state(state)
}

/// `GET /metrics`, gated by `ARCO_METRICS_SECRET` when it is set. The
/// secret stays `Redacted` and is exposed only for the constant-time
/// comparison.
fn metrics_route(metrics_secret: Option<Redacted<String>>) -> MethodRouter<Arc<ServiceState>> {
    let Some(secret) = metrics_secret else {
        return get(metrics::serve_metrics);
    };
    let secret = Arc::new(secret);
    get(move |headers: axum::http::HeaderMap| {
        let secret = Arc::clone(&secret);
        async move {
            let from_custom = headers
                .get("X-Metrics-Secret")
                .and_then(|v| v.to_str().ok());
            let from_bearer = headers
                .get("Authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            let secret_bytes = secret.expose_str().as_bytes();
            let matches_custom =
                from_custom.is_some_and(|value| constant_time_eq(value.as_bytes(), secret_bytes));
            let matches_bearer =
                from_bearer.is_some_and(|value| constant_time_eq(value.as_bytes(), secret_bytes));
            if matches_custom || matches_bearer {
                metrics::serve_metrics().await.into_response()
            } else {
                StatusCode::FORBIDDEN.into_response()
            }
        }
    })
}

/// Router for the internal operations listener (`ARCO_METRICS_ADDR`):
/// `/metrics` with the same secret gate as the service listener, `/health`,
/// and `/ready`, which reports `503 shutting down` once a shutdown signal
/// arrived.
fn build_ops_router(
    state: Arc<ServiceState>,
    metrics_secret: Option<Redacted<String>>,
    shutdown: Shutdown,
) -> Router {
    Router::new()
        .route("/health", get(health))
        .route(
            "/ready",
            get(move |state: State<Arc<ServiceState>>| {
                let shutdown = shutdown.clone();
                async move {
                    if shutdown.is_triggered() {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!({
                                "ready": false,
                                "message": "shutting down"
                            })),
                        )
                            .into_response();
                    }
                    ready(state).await.into_response()
                }
            }),
        )
        .route("/metrics", metrics_route(metrics_secret))
        .with_state(state)
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::iter_on_single_items)]
mod tests {
    use std::collections::BTreeSet;
    use std::ops::Range;

    use super::*;
    use arco_catalog::parquet_util::{LineageEdgeRecord, NamespaceRecord, TableRecord};
    use arco_catalog::{
        CatalogDdlEvent, CatalogDomainManifest, CatalogReader, CatalogWriter, EventWriter,
        LineageDdlEvent, LockGuard, MaterializationRecord, RegisterTableRequest, RootManifest,
        TablePatch, Tier1CompactionError, Tier1Compactor, Tier1Writer, WriteOptions,
    };
    use arco_core::error::Error as CoreError;
    use arco_core::lifecycle::LifecycleConfig;
    use arco_core::storage::{ListPage, MemoryBackend, ObjectMeta, StorageBackend, WriteResult};
    use arco_core::{CatalogPaths, WritePrecondition};
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use bytes::Bytes;
    use tower::util::ServiceExt;

    #[test]
    fn compactor_cli_diagnostics_redact_credentials() {
        let metrics = "compactor-metrics-arg-sentinel";
        let identity = "compactor-id-token-arg-sentinel";
        let url_sentinel = "compactor-url-arg-password-sentinel";
        let url = format!("https://admin:{url_sentinel}@compactor.example");
        let args = Args::try_parse_from([
            "arco-compactor",
            "serve",
            "--metrics-secret",
            metrics,
            "--compactor-id-token",
            identity,
            "--compactor-url",
            &url,
        ])
        .expect("serve arguments");
        let debug = format!("{args:?}");
        for (field, value) in [
            ("metrics_secret", metrics),
            ("compactor_id_token", identity),
            ("compactor_url", url_sentinel),
        ] {
            assert!(
                !debug.contains(value),
                "{field} leaked in compactor CLI Debug"
            );
        }
    }

    #[test]
    fn compactor_help_hides_credential_environment_values() {
        const CHILD: &str = "ARCO_COMPACTOR_HELP_REDACTION_TEST_CHILD";
        const TEST: &str = "tests::compactor_help_hides_credential_environment_values";
        const METRICS: &str = "compactor-help-metrics-secret-sentinel";
        const TOKEN: &str = "compactor-help-id-token-sentinel";
        const PASSWORD: &str = "compactor-help-url-password-sentinel";

        if std::env::var_os(CHILD).is_some() {
            for subcommand in ["serve", "anti-entropy"] {
                let help = Args::try_parse_from(["arco-compactor", subcommand, "--help"])
                    .expect_err("render compactor subcommand help");
                assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
                let help = help.to_string();
                assert!(help.contains("ARCO_COMPACTOR_ID_TOKEN"));
                assert!(help.contains("ARCO_COMPACTOR_URL"));
                if subcommand == "serve" {
                    assert!(help.contains("ARCO_METRICS_SECRET"));
                }
                for (name, value) in [
                    ("ARCO_METRICS_SECRET", METRICS),
                    ("ARCO_COMPACTOR_ID_TOKEN", TOKEN),
                    ("ARCO_COMPACTOR_URL", PASSWORD),
                ] {
                    assert!(
                        !help.contains(value),
                        "{name} value leaked in {subcommand} help"
                    );
                }
            }
            return;
        }

        // Run this parser in a child process with its own environment.
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", TEST])
            .env(CHILD, "1")
            .env("ARCO_METRICS_SECRET", METRICS)
            .env("ARCO_COMPACTOR_ID_TOKEN", TOKEN)
            .env(
                "ARCO_COMPACTOR_URL",
                format!("https://user:{PASSWORD}@compactor.example"),
            )
            .output()
            .expect("run compactor help check in child");
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && log.contains(&format!("test {TEST} ... ok")),
            "compactor help check child failed: {log}"
        );
    }

    fn test_state() -> Arc<ServiceState> {
        test_state_with_scope("acme", "analytics")
    }

    #[derive(Debug, Default)]
    struct ListDeniedBackend {
        inner: MemoryBackend,
    }

    #[async_trait]
    impl StorageBackend for ListDeniedBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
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
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            Err(CoreError::storage(format!(
                "list() is reserved for anti-entropy smoke tests: {prefix}"
            )))
        }

        async fn list_page(
            &self,
            prefix: &str,
            _start_after: Option<&str>,
            _limit: usize,
        ) -> arco_core::Result<ListPage> {
            Err(CoreError::storage(format!(
                "list() is reserved for anti-entropy smoke tests: {prefix}"
            )))
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    fn test_state_with_scope(tenant_id: &str, workspace_id: &str) -> Arc<ServiceState> {
        let storage = Arc::new(MemoryBackend::new());
        test_state_with_backend_and_scope(storage, tenant_id, workspace_id)
    }

    fn test_state_with_backend_and_scope<B>(
        storage: Arc<B>,
        tenant_id: &str,
        workspace_id: &str,
    ) -> Arc<ServiceState>
    where
        B: StorageBackend,
    {
        let scoped_storage =
            ScopedStorage::new(storage, tenant_id, workspace_id).expect("scoped storage");
        let compactor_state = Arc::new(CompactorState::new(60));
        let notification_consumer = NotificationConsumer::new(
            scoped_storage.clone(),
            NotificationConsumerConfig::default(),
        );
        let auto_anti_entropy = AutoAntiEntropyConfig {
            compactor_url: "http://127.0.0.1:8081".into(),
            compactor_audience: None,
            compactor_id_token: None,
            max_objects_per_run: 0,
            reprocess_batch_size: 0,
            reprocess_timeout_secs: 30,
        };
        Arc::new(ServiceState {
            compactor: compactor_state,
            storage: scoped_storage,
            tenant_id: tenant_id.to_string(),
            workspace_id: workspace_id.to_string(),
            notification_consumer: Arc::new(Mutex::new(notification_consumer)),
            auto_anti_entropy,
            repair_automation: RepairAutomationConfig::default(),
            repair_backlog: Arc::new(Mutex::new(RepairBacklogTracker::default())),
            lifecycle: Lifecycle::new(LifecycleConfig::default()),
        })
    }

    async fn initialize_catalog_reconcile_state(storage: &ScopedStorage) {
        // Full-scope repair deletions build the fail-closed GC protection set,
        // which requires every domain head to be readable.
        Tier1Writer::new(storage.clone())
            .initialize()
            .await
            .expect("initialize tier1");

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
    }

    async fn publish_catalog_reconcile_snapshot(storage: &ScopedStorage, version: u64) {
        let snapshot_path = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, version);
        let mut snapshot = arco_catalog::manifest::SnapshotInfo::new(version, snapshot_path);
        snapshot.add_file(arco_catalog::manifest::SnapshotFile {
            path: "current.parquet".to_string(),
            checksum_sha256: "ab".repeat(32),
            byte_size: 1,
            row_count: 1,
            position_range: None,
        });
        let manifest = CatalogDomainManifest {
            manifest_id: arco_catalog::manifest::format_manifest_id(version),
            epoch: version,
            previous_manifest_path: (version > 1).then(|| {
                CatalogPaths::domain_manifest_snapshot(
                    CatalogDomain::Catalog,
                    &arco_catalog::manifest::format_manifest_id(version - 1),
                )
            }),
            writer_session_id: Some("route-test".to_string()),
            snapshot_version: version,
            snapshot_path: CatalogPaths::snapshot_dir(CatalogDomain::Catalog, version),
            snapshot: Some(snapshot),
            watermark_event_id: None,
            last_commit_id: None,
            fencing_token: Some(version),
            commit_ulid: None,
            parent_hash: None,
            updated_at: arco_core::test_inputs::now(),
        };
        let manifest_path =
            CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &manifest.manifest_id);
        storage
            .put_raw(
                &manifest_path,
                Bytes::from(serde_json::to_vec(&manifest).expect("serialize manifest")),
                WritePrecondition::None,
            )
            .await
            .expect("write manifest");
        let pointer = arco_catalog::manifest::DomainManifestPointer {
            manifest_id: manifest.manifest_id.clone(),
            manifest_path,
            epoch: manifest.fencing_token.unwrap_or(manifest.epoch),
            parent_pointer_hash: None,
            updated_at: arco_core::test_inputs::now(),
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
                &CatalogPaths::snapshot_file(CatalogDomain::Catalog, version, "current.parquet"),
                Bytes::from_static(b"current"),
                WritePrecondition::None,
            )
            .await
            .expect("write current snapshot");
    }

    async fn seed_catalog_reconcile_state_with_old_snapshot(storage: &ScopedStorage) -> String {
        initialize_catalog_reconcile_state(storage).await;
        publish_catalog_reconcile_snapshot(storage, 1).await;

        let old_snapshot =
            CatalogPaths::snapshot_file(CatalogDomain::Catalog, 0, "old-route-test.parquet");
        storage
            .put_raw(
                &old_snapshot,
                Bytes::from_static(b"old"),
                WritePrecondition::None,
            )
            .await
            .expect("write old snapshot");

        old_snapshot
    }

    // Both callers use a current-thread test runtime for the thread-bound clock.
    #[allow(clippy::future_not_send)]
    async fn seed_recently_replaced_day_old_snapshot(storage: &ScopedStorage) -> String {
        initialize_catalog_reconcile_state(storage).await;
        {
            let _clock =
                arco_core::test_inputs::FixedInputs::at(Utc::now() - chrono::Duration::days(1));
            publish_catalog_reconcile_snapshot(storage, 1).await;
        }
        for version in 2..=11 {
            publish_catalog_reconcile_snapshot(storage, version).await;
        }
        CatalogPaths::snapshot_file(CatalogDomain::Catalog, 1, "current.parquet")
    }

    fn rendered_metric_value(rendered: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
        rendered.lines().find_map(|line| {
            if !line.starts_with(name)
                || !labels
                    .iter()
                    .all(|(key, value)| line.contains(&format!(r#"{key}="{value}""#)))
            {
                return None;
            }
            line.rsplit_once(' ')?.1.parse::<f64>().ok()
        })
    }

    fn test_internal_auth_state() -> Arc<InternalAuthState> {
        let config = InternalOidcConfig::hs256_for_tests(
            "https://accounts.google.com",
            "https://compactor.internal",
            "test-secret",
            [String::from("svc-compactor")]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            BTreeSet::new(),
            true,
        );
        let verifier = InternalOidcVerifier::new(config).expect("test verifier");
        Arc::new(InternalAuthState {
            verifier: Arc::new(verifier),
            enforce: true,
        })
    }

    fn test_report_only_internal_auth_state() -> Arc<InternalAuthState> {
        let config = InternalOidcConfig::hs256_for_tests(
            "https://accounts.google.com",
            "https://compactor.internal",
            "test-secret",
            BTreeSet::from([String::from("svc-compactor")]),
            BTreeSet::new(),
            false,
        );
        let verifier = InternalOidcVerifier::new(config).expect("test verifier");
        Arc::new(InternalAuthState {
            verifier: Arc::new(verifier),
            enforce: false,
        })
    }

    #[test]
    fn startup_rejects_missing_internal_auth_configuration() {
        let error = build_internal_auth_from_config(None)
            .err()
            .expect("catalog compactor must not start without internal auth");
        assert!(error.to_string().contains("ARCO_INTERNAL_AUTH_ISSUER"));
    }

    #[test]
    fn startup_rejects_report_only_internal_auth() {
        let config = InternalOidcConfig::hs256_for_tests(
            "https://accounts.google.com",
            "https://compactor.internal",
            "test-secret",
            BTreeSet::from([String::from("svc-compactor")]),
            BTreeSet::new(),
            false,
        );
        let error = build_internal_auth_from_config(Some(config))
            .err()
            .expect("catalog compactor must enforce internal auth");
        assert!(
            error
                .to_string()
                .contains("ARCO_INTERNAL_AUTH_ENFORCE=true")
        );
    }

    #[test]
    fn test_normalize_metrics_secret_trims_empty() {
        assert!(normalize_metrics_secret(Some("  ".into())).is_none());
        assert_eq!(
            normalize_metrics_secret(Some("  secret  ".into())),
            Some("secret".into())
        );
    }

    #[test]
    fn test_parse_catalog_domain_accepts_supported_values() {
        assert_eq!(
            parse_catalog_domain("catalog").unwrap(),
            CatalogDomain::Catalog
        );
        assert_eq!(
            parse_catalog_domain("lineage").unwrap(),
            CatalogDomain::Lineage
        );
        assert_eq!(
            parse_catalog_domain("executions").unwrap(),
            CatalogDomain::Executions
        );
        assert_eq!(
            parse_catalog_domain("search").unwrap(),
            CatalogDomain::Search
        );
    }

    #[test]
    fn test_reconcile_request_defaults_to_full_scope() {
        let request: ReconcileRequest =
            serde_json::from_str(r#"{"domain":"catalog","repair":true}"#)
                .expect("parse reconcile request");
        assert_eq!(request.effective_repair_scope(), RepairScope::Full);
    }

    #[test]
    fn test_repair_automation_config_defaults_to_non_destructive_dry_run() {
        let config =
            RepairAutomationConfig::from_env_reader(|_| None).expect("default repair config");

        assert_eq!(
            config.mode,
            RepairAutomationMode::DryRun,
            "destructive repair enforcement must be explicit opt-in (#357)"
        );
        assert_eq!(config.interval, Duration::from_mins(5));
        assert_eq!(config.scope, RepairScope::Full);
        assert_eq!(
            config.domains,
            vec![
                CatalogDomain::Catalog,
                CatalogDomain::Lineage,
                CatalogDomain::Search,
            ]
        );
    }

    #[test]
    fn test_repair_automation_config_parses_enforce_full_scope_and_domains() {
        let config = RepairAutomationConfig::from_env_reader(|key| match key {
            "ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE" => Some("enforce".to_string()),
            "ARCO_COMPACTOR_REPAIR_AUTOMATION_INTERVAL_SECS" => Some("42".to_string()),
            "ARCO_COMPACTOR_REPAIR_AUTOMATION_SCOPE" => Some("full".to_string()),
            "ARCO_COMPACTOR_REPAIR_AUTOMATION_DOMAINS" => {
                Some("search, catalog, search".to_string())
            }
            _ => None,
        })
        .expect("parse repair automation config");

        assert_eq!(config.mode, RepairAutomationMode::Enforce);
        assert_eq!(config.interval, Duration::from_secs(42));
        assert_eq!(config.scope, RepairScope::Full);
        assert_eq!(
            config.domains,
            vec![CatalogDomain::Search, CatalogDomain::Catalog]
        );
    }

    #[tokio::test]
    async fn test_metrics_gate_disabled_when_secret_empty() {
        metrics::init_metrics();
        let state = test_state();
        let router = build_router(
            state,
            normalize_metrics_secret(Some("  ".into())),
            test_report_only_internal_auth_state(),
        );
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_metrics_gate_accepts_x_metrics_secret() {
        metrics::init_metrics();
        let state = test_state();
        let router = build_router(
            state,
            Some("topsecret".into()),
            test_report_only_internal_auth_state(),
        );
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Metrics-Secret", "topsecret")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_metrics_gate_accepts_bearer_secret() {
        metrics::init_metrics();
        let state = test_state();
        let router = build_router(
            state,
            Some("topsecret".into()),
            test_report_only_internal_auth_state(),
        );
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("Authorization", "Bearer topsecret")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_metrics_gate_rejects_missing_or_wrong_secret() {
        let state = test_state();
        let router = build_router(
            Arc::clone(&state),
            Some("topsecret".into()),
            test_report_only_internal_auth_state(),
        );
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let router = build_router(
            state,
            Some("topsecret".into()),
            test_report_only_internal_auth_state(),
        );
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Metrics-Secret", "wrong")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn test_metrics_gate_accepts_when_both_headers_present() {
        metrics::init_metrics();
        let state = test_state();
        let router = build_router(
            state,
            Some("topsecret".into()),
            test_report_only_internal_auth_state(),
        );
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Metrics-Secret", "wrong")
                    .header("Authorization", "Bearer topsecret")
                    .body(Body::empty())
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_reconcile_endpoint_defaults_to_full_scope() {
        let state = test_state();
        let old_snapshot = seed_catalog_reconcile_state_with_old_snapshot(&state.storage).await;
        let router = build_router(state.clone(), None, test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/reconcile")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"domain":"catalog","repair":true}"#.to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            state
                .storage
                .head_raw(&old_snapshot)
                .await
                .expect("head old snapshot")
                .is_some(),
            "default repair scope must retain the old snapshot"
        );
    }

    #[tokio::test]
    async fn test_reconcile_endpoint_full_scope_preserves_recent_candidates() {
        let state = test_state();
        let old_snapshot = seed_catalog_reconcile_state_with_old_snapshot(&state.storage).await;
        let router = build_router(state.clone(), None, test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/reconcile")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"domain":"catalog","repair":true,"repairScope":"full"}"#.to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            state
                .storage
                .head_raw(&old_snapshot)
                .await
                .expect("head old snapshot")
                .is_some(),
            "full-scope repair must retain the old snapshot"
        );
    }

    #[tokio::test]
    async fn explicit_repair_preserves_recently_replaced_day_old_snapshot() {
        let state = test_state();
        let old_snapshot = seed_recently_replaced_day_old_snapshot(&state.storage).await;
        let router = build_router(state.clone(), None, test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/reconcile")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"domain":"catalog","repair":true,"repairScope":"full"}"#,
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
        state
            .storage
            .get_raw(&old_snapshot)
            .await
            .expect("explicit repair must preserve the recently replaced day-old snapshot");
    }

    #[tokio::test]
    async fn automated_repair_preserves_recently_replaced_day_old_snapshot() {
        let mut state = test_state();
        let automation = &mut Arc::get_mut(&mut state)
            .expect("unshared state")
            .repair_automation;
        automation.mode = RepairAutomationMode::Enforce;
        automation.domains = vec![CatalogDomain::Catalog];
        let old_snapshot = seed_recently_replaced_day_old_snapshot(&state.storage).await;

        run_repair_automation_once(&state).await;

        state
            .storage
            .get_raw(&old_snapshot)
            .await
            .expect("automated repair must preserve the recently replaced day-old snapshot");
    }

    #[tokio::test]
    async fn test_sync_compact_handler_does_not_require_list_permission() {
        let state = test_state_with_backend_and_scope(
            Arc::new(ListDeniedBackend::default()),
            "list-denied-tenant",
            "list-denied-workspace",
        );
        let router = build_router(state, None, test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/sync-compact")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "domain": "catalog",
                            "event_paths": ["ledger/catalog/01JFXYZ.json"],
                            "fencing_token": 1,
                            "lock_path": "locks/not-the-canonical-lock.json"
                        })
                        .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("read response body");
        let json: serde_json::Value =
            serde_json::from_slice(&body).expect("parse sync-compact response");
        assert_eq!(json["error"], "validation_error");
        assert!(
            !json["message"]
                .as_str()
                .unwrap_or_default()
                .contains("list() is reserved"),
            "sync-compact smoke should not depend on bucket list permission: {json}"
        );
    }

    #[tokio::test]
    async fn test_anti_entropy_handler_is_the_only_list_authorized_path() {
        let state = test_state_with_backend_and_scope(
            Arc::new(ListDeniedBackend::default()),
            "list-denied-tenant",
            "list-denied-workspace",
        );
        let _ = seed_catalog_reconcile_state_with_old_snapshot(&state.storage).await;
        let router = build_router(state, None, test_report_only_internal_auth_state());

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/anti-entropy")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "domain": "catalog",
                            "tenant_id": "list-denied-tenant",
                            "workspace_id": "list-denied-workspace",
                            "max_objects_per_run": 1
                        })
                        .to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("read response body");
        let json: serde_json::Value =
            serde_json::from_slice(&body).expect("parse anti-entropy response");
        assert_eq!(json["error"], "anti_entropy_failed");
        assert!(
            json["message"]
                .as_str()
                .unwrap_or_default()
                .contains("list() is reserved"),
            "anti-entropy smoke should fail specifically on list permission boundary: {json}"
        );
    }

    #[tokio::test]
    async fn test_repair_automation_busy_refreshes_backlog_age_metrics() {
        let handle = metrics::init_metrics();
        let state = test_state_with_scope("busy-metrics-tenant", "busy-metrics-workspace");

        {
            let mut backlog = state.repair_backlog.lock().await;
            let _ = backlog
                .domains
                .entry(CatalogDomain::Catalog)
                .or_default()
                .update(
                    1,
                    Some("missing_current_head_commit_record:state/catalog/commits/00000000000000000001.json".to_string()),
                    Utc::now() - chrono::Duration::minutes(20),
                );
        }

        let compaction_guard = state.compactor.compaction_lock.lock().await;
        run_repair_automation_once(&state).await;
        drop(compaction_guard);

        let rendered = handle.render();
        let labels = [
            ("domain", CatalogDomain::Catalog.as_str()),
            ("tenant_id", "busy-metrics-tenant"),
            ("workspace_id", "busy-metrics-workspace"),
        ];
        let age_seconds = rendered_metric_value(
            &rendered,
            "arco_catalog_repair_backlog_age_seconds",
            &labels,
        )
        .expect("backlog age metric");
        assert!(
            age_seconds >= 60.0,
            "busy repair automation should refresh backlog age metrics, got {age_seconds} from {rendered}"
        );
    }

    #[tokio::test]
    async fn test_reconcile_endpoint_requires_internal_auth_when_enforced() {
        let router = build_router(test_state(), None, test_internal_auth_state());
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/internal/reconcile")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"domain":"catalog","repair":false}"#.to_string(),
                    ))
                    .expect("request build failed"),
            )
            .await
            .expect("request failed");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    async fn status_and_body(router: Router, request: Request<Body>) -> (StatusCode, String) {
        let response = router.oneshot(request).await.expect("request failed");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("read body");
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    fn get_request(path: &str) -> Request<Body> {
        Request::builder()
            .uri(path)
            .body(Body::empty())
            .expect("request build failed")
    }

    #[tokio::test]
    async fn ops_router_serves_metrics_health_and_draining_ready() {
        metrics::init_metrics();
        let state = test_state();
        state.compactor.mark_ready();
        state.compactor.record_success();
        let shutdown = Shutdown::new();
        let router = build_ops_router(
            Arc::clone(&state),
            Some("topsecret".into()),
            shutdown.clone(),
        );

        let (status, _) = status_and_body(router.clone(), get_request("/health")).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = status_and_body(router.clone(), get_request("/ready")).await;
        assert_eq!(status, StatusCode::OK);

        // Same secret gate as the service listener.
        let (status, _) = status_and_body(router.clone(), get_request("/metrics")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = status_and_body(
            router.clone(),
            Request::builder()
                .uri("/metrics")
                .header("Authorization", "Bearer topsecret")
                .body(Body::empty())
                .expect("request build failed"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        shutdown.trigger();
        let (status, body) = status_and_body(router.clone(), get_request("/ready")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("shutting down"), "{body}");
        let (status, _) = status_and_body(router, get_request("/health")).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn compaction_loop_stops_starting_cycles_after_shutdown() {
        let state = test_state();
        let shutdown = Shutdown::new();
        let handle = tokio::spawn(run_compaction_loop(
            Arc::clone(&state),
            Duration::from_hours(1),
            shutdown.clone(),
        ));
        // The startup cycle runs, then the loop waits a full interval.
        tokio::time::timeout(Duration::from_secs(10), async {
            while state
                .compactor
                .successful_compactions
                .load(Ordering::Relaxed)
                + state.compactor.failed_compactions.load(Ordering::Relaxed)
                == 0
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("startup compaction cycle should run");

        shutdown.trigger();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("loop must return after shutdown instead of waiting for the next tick")
            .expect("loop task");
        assert!(
            !state
                .compactor
                .compaction_in_progress
                .load(Ordering::Acquire)
        );
    }

    fn test_state_with_lifecycle(lifecycle: &Lifecycle) -> Arc<ServiceState> {
        let mut state = Arc::try_unwrap(test_state())
            .unwrap_or_else(|_| panic!("fresh test state is uniquely owned"));
        state.lifecycle = lifecycle.clone();
        Arc::new(state)
    }

    fn compact_request() -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/compact")
            .body(Body::empty())
            .expect("request build failed")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_joins_an_accepted_on_demand_cycle() {
        let lifecycle = Lifecycle::new(LifecycleConfig {
            shutdown_timeout: Duration::from_secs(10),
            critical_grace: Duration::from_secs(10),
            metrics_addr: None,
        });
        let state = test_state_with_lifecycle(&lifecycle);
        let router = build_router(
            Arc::clone(&state),
            None,
            test_report_only_internal_auth_state(),
        );
        // A periodic cycle holds the lock, so the accepted cycle cannot start yet.
        let periodic = state.compactor.compaction_lock.lock().await;
        let (status, _) = status_and_body(router, compact_request()).await;
        assert_eq!(status, StatusCode::ACCEPTED);

        lifecycle.shutdown().trigger();
        let drain = tokio::spawn({
            let lifecycle = lifecycle.clone();
            async move { lifecycle.run("test", async { Ok::<(), String>(()) }).await }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !drain.is_finished(),
            "the accepted cycle must hold the drain"
        );

        drop(periodic);
        tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .expect("drain ends once the accepted cycle ran")
            .expect("drain task")
            .expect("clean drain");
        let cycles = state
            .compactor
            .successful_compactions
            .load(Ordering::Relaxed)
            + state.compactor.failed_compactions.load(Ordering::Relaxed);
        assert_eq!(cycles, 1, "the accepted cycle ran before exit");
    }

    fn cycles_run(state: &ServiceState) -> u64 {
        state
            .compactor
            .successful_compactions
            .load(Ordering::Relaxed)
            + state.compactor.failed_compactions.load(Ordering::Relaxed)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn periodic_cycle_waiting_on_the_lock_does_not_start_after_shutdown() {
        let lifecycle = Lifecycle::new(LifecycleConfig::default());
        let state = test_state_with_lifecycle(&lifecycle);
        let router = build_router(
            Arc::clone(&state),
            None,
            test_report_only_internal_auth_state(),
        );
        // A cycle holds the lock. A periodic tick fired and queues on it, and
        // a `/compact` is accepted (202) behind it as well.
        let running = state.compactor.compaction_lock.lock().await;
        let periodic = tokio::spawn({
            let state = Arc::clone(&state);
            let shutdown = lifecycle.shutdown().clone();
            async move { run_compaction_cycle_guarded(&state, CycleOrigin::Periodic(&shutdown)).await }
        });
        let (status, _) = status_and_body(router, compact_request()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        tokio::time::sleep(Duration::from_millis(50)).await;

        lifecycle.shutdown().trigger();
        let ran = tokio::time::timeout(Duration::from_secs(5), periodic)
            .await
            .expect("the queued periodic cycle gives up on shutdown")
            .expect("periodic task");
        assert!(!ran, "no periodic cycle may start once shutdown fired");

        drop(running);
        tokio::time::timeout(
            Duration::from_secs(10),
            lifecycle.run("test", async { Ok::<(), String>(()) }),
        )
        .await
        .expect("drain ends")
        .expect("clean drain");
        assert_eq!(cycles_run(&state), 1, "only the accepted /compact ran");
    }

    #[tokio::test]
    async fn compact_is_refused_once_shutdown_begins() {
        let lifecycle = Lifecycle::new(LifecycleConfig::default());
        let state = test_state_with_lifecycle(&lifecycle);
        let router = build_router(state, None, test_report_only_internal_auth_state());
        lifecycle.shutdown().trigger();
        let (status, body) = status_and_body(router, compact_request()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("shutting_down"), "{body}");
    }

    #[tokio::test]
    async fn compaction_loop_prefers_shutdown_over_a_ready_tick() {
        let shutdown = Shutdown::new();
        let mut interval = tokio::time::interval(Duration::from_millis(1));
        interval.tick().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        // Both the tick and the shutdown are ready: shutdown must win.
        shutdown.trigger();
        assert!(!next_tick_or_shutdown(&mut interval, &shutdown, "test").await);
    }

    /// Serves the compactor's own routes on a local port and returns a state
    /// whose automatic anti-entropy pass resubmits missed events to them.
    async fn serving_state_with_auto_anti_entropy() -> Arc<ServiceState> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let mut state = Arc::try_unwrap(test_state())
            .unwrap_or_else(|_| panic!("fresh test state is uniquely owned"));
        // The domains `serve` accepts.
        state.notification_consumer = Arc::new(Mutex::new(NotificationConsumer::new(
            state.storage.clone(),
            NotificationConsumerConfig {
                domains: COMPACTION_DOMAINS.map(String::from).to_vec(),
                ..NotificationConsumerConfig::default()
            },
        )));
        state.auto_anti_entropy = AutoAntiEntropyConfig {
            compactor_url: Redacted::new(format!("http://{addr}")),
            compactor_audience: None,
            compactor_id_token: Some("test-token".into()),
            max_objects_per_run: 100,
            reprocess_batch_size: 100,
            reprocess_timeout_secs: 30,
        };
        let state = Arc::new(state);
        let router = build_router(
            Arc::clone(&state),
            None,
            test_report_only_internal_auth_state(),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        state
    }

    fn catalog_writer(storage: &ScopedStorage) -> CatalogWriter {
        CatalogWriter::new(storage.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())))
    }

    /// Takes the catalog lock and stalls until it has expired.
    async fn stall_past_catalog_lock(tier1: &Tier1Writer) -> LockGuard<dyn StorageBackend> {
        let stalled = tier1
            .acquire_lock(Duration::from_millis(50), 1)
            .await
            .expect("stalled writer takes the lock");
        tokio::time::sleep(Duration::from_millis(100)).await;
        stalled
    }

    /// Appends `event` as the stalled writer and checks that compaction
    /// refuses its fencing token.
    async fn append_refused_event(
        storage: &ScopedStorage,
        tier1: &Tier1Writer,
        stalled: &LockGuard<dyn StorageBackend>,
        event: &CatalogDdlEvent,
    ) {
        let event_id = tier1
            .append_ledger_event(stalled, CatalogDomain::Catalog, event, "stalled")
            .await
            .expect("the append does not check the lock");
        let refused = Tier1Compactor::new(storage.clone())
            .sync_compact(
                "catalog",
                vec![CatalogPaths::ledger_event(
                    CatalogDomain::Catalog,
                    &event_id.to_string(),
                )],
                stalled.fencing_token().sequence(),
            )
            .await
            .expect_err("compaction refuses the stalled writer");
        assert!(
            matches!(refused, Tier1CompactionError::StaleFencingToken { .. }),
            "unexpected refusal: {refused}"
        );
    }

    fn namespace_created(name: &str) -> CatalogDdlEvent {
        CatalogDdlEvent::NamespaceCreated {
            namespace: NamespaceRecord {
                id: "018f0000-0000-7000-8000-000000000890".to_string(),
                catalog_id: None,
                name: name.to_string(),
                description: None,
                properties_json: None,
                storage_root: None,
                created_at: 1_710_000_000_000,
                updated_at: 1_710_000_000_000,
                owner_principal_id: None,
            },
        }
    }

    #[tokio::test]
    async fn auto_anti_entropy_does_not_revert_an_update_with_a_refused_catalog_event() {
        let state = serving_state_with_auto_anti_entropy().await;
        let writer = catalog_writer(&state.storage);
        writer.initialize().await.expect("initialize");
        writer
            .create_namespace("sales", None, WriteOptions::default())
            .await
            .expect("create namespace");
        let loaded = writer
            .register_table(
                RegisterTableRequest {
                    namespace: "sales".to_string(),
                    name: "orders".to_string(),
                    description: None,
                    location: None,
                    format: Some("parquet".to_string()),
                    columns: Vec::new(),
                },
                WriteOptions::default(),
            )
            .await
            .expect("register table");

        // Writer A loads the table under the lock, then stalls past its lease.
        let tier1 = Tier1Writer::new(state.storage.clone());
        let stalled = stall_past_catalog_lock(&tier1).await;
        let mut stale_table = TableRecord::try_from(&loaded).expect("table record");
        stale_table.description = Some("stalled writer".to_string());

        // Writer B takes the lock over and its update is acknowledged.
        writer
            .update_table(
                "sales",
                "orders",
                TablePatch {
                    description: Some(Some("acknowledged".to_string())),
                    ..TablePatch::default()
                },
                WriteOptions::default(),
            )
            .await
            .expect("acknowledged update");

        append_refused_event(
            &state.storage,
            &tier1,
            &stalled,
            &CatalogDdlEvent::TableUpdated { table: stale_table },
        )
        .await;

        run_compaction_cycle(&state).await.expect("automatic pass");

        let table = CatalogReader::new(state.storage.clone())
            .get_table("sales", "orders")
            .await
            .expect("read table")
            .expect("table exists");
        assert_eq!(
            table.description.as_deref(),
            Some("acknowledged"),
            "the automatic pass applied an event that fencing refused"
        );
    }

    #[tokio::test]
    async fn auto_anti_entropy_leaves_a_refused_catalog_event_unapplied_without_a_later_commit() {
        let state = serving_state_with_auto_anti_entropy().await;
        let tier1 = Tier1Writer::new(state.storage.clone());
        tier1.initialize().await.expect("initialize");
        let before = tier1.read_manifest().await.expect("manifest").catalog;

        let stalled = stall_past_catalog_lock(&tier1).await;
        append_refused_event(
            &state.storage,
            &tier1,
            &stalled,
            &namespace_created("refused"),
        )
        .await;

        run_compaction_cycle(&state).await.expect("automatic pass");

        let after = tier1.read_manifest().await.expect("manifest").catalog;
        assert_eq!(
            after.manifest_id, before.manifest_id,
            "the automatic pass applied an event that fencing refused"
        );
        assert_eq!(after.watermark_event_id, before.watermark_event_id);
    }

    #[tokio::test]
    async fn auto_anti_entropy_processes_lineage_and_executions_despite_a_bad_catalog_event() {
        let state = serving_state_with_auto_anti_entropy().await;
        let tier1 = Tier1Writer::new(state.storage.clone());
        tier1.initialize().await.expect("initialize");
        // A pass over the catalog domain fails on this event.
        state
            .storage
            .put_raw(
                "ledger/catalog/01JFXYZ0000000000000000000.json",
                Bytes::from_static(b"not an event"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("seed bad catalog event");
        let events = EventWriter::new(state.storage.clone());
        let lineage = events
            .append(
                CatalogDomain::Lineage,
                &LineageDdlEvent::EdgesAdded {
                    edges: vec![LineageEdgeRecord {
                        id: "edge-1".to_string(),
                        source_id: "a".to_string(),
                        target_id: "b".to_string(),
                        edge_type: "derives_from".to_string(),
                        run_id: None,
                        created_at: 1_710_000_000_000,
                    }],
                },
            )
            .await
            .expect("append lineage event");
        let execution = events
            .append(
                CatalogDomain::Executions,
                &MaterializationRecord {
                    materialization_id: "mat-1".to_string(),
                    asset_id: "asset-1".to_string(),
                    row_count: 1,
                    byte_size: 1,
                },
            )
            .await
            .expect("append executions event");

        run_compaction_cycle(&state).await.expect("automatic pass");

        let manifest = tier1.read_manifest().await.expect("manifest");
        assert_eq!(
            manifest.lineage.watermark_event_id,
            Some(lineage.to_string())
        );
        assert_eq!(
            manifest.executions.watermark_event_id,
            Some(format!("{execution}.json"))
        );
    }

    #[tokio::test]
    async fn manual_anti_entropy_route_still_reprocesses_catalog_events() {
        let state = serving_state_with_auto_anti_entropy().await;
        let tier1 = Tier1Writer::new(state.storage.clone());
        tier1.initialize().await.expect("initialize");
        let missed = EventWriter::new(state.storage.clone())
            .append(CatalogDomain::Catalog, &namespace_created("missed"))
            .await
            .expect("append catalog event");

        let router = build_router(
            Arc::clone(&state),
            None,
            test_report_only_internal_auth_state(),
        );
        let request = Request::builder()
            .method("POST")
            .uri("/internal/anti-entropy")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "domain": "catalog",
                    "tenant_id": state.tenant_id,
                    "workspace_id": state.workspace_id,
                    "max_objects_per_run": 100,
                    "compactor_url": state.auto_anti_entropy.compactor_url.expose_str(),
                    "compactor_id_token": "test-token"
                })
                .to_string(),
            ))
            .expect("request build failed");
        let (status, body) = status_and_body(router, request).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        let result: serde_json::Value = serde_json::from_str(&body).expect("response JSON");
        assert_eq!(result["missed_events"], 1);
        assert_eq!(
            tier1
                .read_manifest()
                .await
                .expect("manifest")
                .catalog
                .watermark_event_id,
            Some(missed.to_string())
        );
    }

    #[test]
    fn healthcheck_subcommand_needs_no_service_settings() {
        let args = Args::try_parse_from([
            "arco-compactor",
            "healthcheck",
            "--ready",
            "--port",
            "9100",
            "--timeout-secs",
            "5",
        ])
        .expect("healthcheck parses without tenant or storage settings");
        match args.command {
            Commands::Healthcheck {
                ready,
                port,
                addr,
                timeout_secs,
            } => {
                assert!(ready);
                assert_eq!(port, Some(9100));
                assert_eq!(addr, None);
                assert_eq!(timeout_secs, 5);
            }
            other => panic!("unexpected command {other:?}"),
        }
        assert!(
            Args::try_parse_from(["arco-compactor", "healthcheck", "--timeout-secs", "0"]).is_err()
        );
        let conflict = Args::try_parse_from([
            "arco-compactor",
            "healthcheck",
            "--port",
            "1",
            "--addr",
            "127.0.0.1:2",
        ])
        .expect_err("--port and --addr are mutually exclusive");
        assert_eq!(conflict.exit_code(), 2);
    }
}
