//! Server configuration.

use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use arco_catalog::{CatalogAuthorityBinding, CatalogAuthorityBindings};
pub use arco_core::TaskTokenConfig;
use arco_core::{Error, MAX_TASK_TOKEN_TTL_SECONDS, Redacted, Result};
pub use arco_uc::GovernedCatalogReadConfig;

use crate::rate_limit::RateLimitConfig;

/// Deployment posture for runtime guardrails.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum Posture {
    /// Local development posture (debug allowed).
    #[default]
    Dev,
    /// Internal deployment posture (debug forbidden).
    Private,
    /// Public deployment posture (debug forbidden).
    Public,
}

impl Posture {
    /// Returns true when posture is dev.
    #[must_use]
    pub fn is_dev(self) -> bool {
        matches!(self, Self::Dev)
    }

    /// Returns true when posture is public.
    #[must_use]
    pub fn is_public(self) -> bool {
        matches!(self, Self::Public)
    }
}

/// Compactor auth mode for sync compaction calls.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CompactorAuthMode {
    /// Do not attach authorization headers.
    #[default]
    None,
    /// Attach a static bearer token configured via environment.
    StaticBearer,
    /// Fetch a GCP identity token from metadata server.
    GcpIdToken,
}

/// Compactor auth configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CompactorAuthConfig {
    /// Auth mode.
    #[serde(default)]
    pub mode: CompactorAuthMode,
    /// Static bearer token for `static_bearer` mode.
    #[serde(default, skip_serializing)]
    pub static_bearer_token: Option<Redacted<String>>,
    /// Audience override for `gcp_id_token` mode.
    #[serde(default)]
    pub audience: Option<String>,
    /// Metadata URL override for `gcp_id_token` mode (primarily tests).
    #[serde(default, skip_serializing)]
    pub metadata_url: Option<Redacted<String>>,
}

impl CompactorAuthConfig {
    /// No auth mode.
    #[must_use]
    pub fn none() -> Self {
        Self {
            mode: CompactorAuthMode::None,
            static_bearer_token: None,
            audience: None,
            metadata_url: None,
        }
    }

    /// Static bearer auth helper.
    #[must_use]
    pub fn static_bearer(token: impl Into<String>) -> Self {
        Self {
            mode: CompactorAuthMode::StaticBearer,
            static_bearer_token: Some(Redacted::new(token.into())),
            audience: None,
            metadata_url: None,
        }
    }

    /// GCP id token auth helper.
    #[must_use]
    pub fn gcp_id_token(audience: Option<&str>) -> Self {
        Self {
            mode: CompactorAuthMode::GcpIdToken,
            static_bearer_token: None,
            audience: audience.map(str::to_string),
            metadata_url: None,
        }
    }

    /// Test helper to override metadata URL.
    #[must_use]
    pub fn with_metadata_url(mut self, metadata_url: impl Into<String>) -> Self {
        self.metadata_url = Some(Redacted::new(metadata_url.into()));
        self
    }

    /// Validates auth settings.
    ///
    /// # Errors
    ///
    /// Returns an error if required fields for the active mode are missing.
    pub fn validate(&self, debug: bool) -> Result<()> {
        if self.mode == CompactorAuthMode::StaticBearer
            && self
                .static_bearer_token
                .as_ref()
                .map(Redacted::expose_str)
                .is_none_or(|token| token.trim().is_empty())
        {
            return Err(Error::InvalidInput(
                "ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN is required when ARCO_COMPACTOR_AUTH_MODE=static_bearer"
                    .to_string(),
            ));
        }
        if !debug && self.metadata_url.is_some() {
            return Err(Error::InvalidInput(
                "ARCO_COMPACTOR_GCP_METADATA_URL is only allowed when ARCO_DEBUG=true".to_string(),
            ));
        }
        Ok(())
    }
}

/// Configuration for the Arco API server.
///
/// Serialized diagnostics omit credential inputs.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent deployment flags"
)]
pub struct Config {
    /// HTTP server port.
    pub http_port: u16,

    /// gRPC server port.
    pub grpc_port: u16,

    /// IP address shared by the HTTP and gRPC listeners.
    #[serde(default = "default_bind_ip")]
    pub bind_ip: std::net::IpAddr,

    /// Operator-owned configuration file for the exact worker-pull pilot scope.
    #[serde(default)]
    pub worker_pull_pilot_path: Option<std::path::PathBuf>,

    /// Optional shared secret required to access `/metrics`.
    ///
    /// When set to a non-empty value, callers must provide either:
    /// - `X-Metrics-Secret: <secret>`, or
    /// - `Authorization: Bearer <secret>`
    ///
    /// Empty/whitespace values are treated as unset.
    #[serde(default, skip_serializing)]
    pub metrics_secret: Option<Redacted<String>>,

    /// Enable debug mode.
    ///
    /// When enabled:
    /// - `RequestContext` is extracted from `X-Tenant-Id` / `X-Workspace-Id` headers (dev/tests)
    ///
    /// When disabled:
    /// - `Authorization` is required (JWT claim extraction + signature verification)
    pub debug: bool,

    /// Deployment posture (dev/private/public) for runtime guardrails.
    #[serde(default)]
    pub posture: Posture,

    /// CORS configuration.
    #[serde(default)]
    pub cors: CorsConfig,

    /// JWT authentication configuration (used when `debug` is false).
    #[serde(default)]
    pub jwt: JwtConfig,

    /// Task callback token authentication configuration.
    #[serde(default)]
    pub task_token: TaskTokenConfig,

    /// Rate limiting configuration (denial-of-wallet protection).
    #[serde(default)]
    pub rate_limit: RateLimitConfig,

    /// Storage configuration (bucket/backend selection).
    #[serde(default)]
    pub storage: StorageConfig,

    /// Compactor base URL for sync compaction (e.g., `<http://compactor:8081>`).
    #[serde(default, skip_serializing)]
    pub compactor_url: Option<Redacted<String>>,

    /// Compactor auth mode/token/audience for sync compaction calls.
    #[serde(default)]
    pub compactor_auth: CompactorAuthConfig,

    /// Orchestration compactor base URL for sync compaction (e.g., `<http://arco-flow-compactor:8080>`).
    #[serde(default, skip_serializing)]
    pub orchestration_compactor_url: Option<Redacted<String>>,

    /// Cutoff timestamp for strict `run_key` fingerprint validation (RFC3339).
    ///
    /// Reservations created before this cutoff allow missing fingerprints for backward compatibility.
    #[serde(default)]
    pub run_key_fingerprint_cutoff: Option<DateTime<Utc>>,

    /// Cutoff timestamp for strict time partition string validation (RFC3339).
    ///
    /// After this cutoff, time partitions must use `d:`/`t:` tagged values.
    #[serde(default)]
    pub partition_time_string_cutoff: Option<DateTime<Utc>>,

    /// Code version to stamp on new runs (e.g., deployment version or git SHA).
    #[serde(default)]
    pub code_version: Option<String>,

    /// Iceberg REST Catalog configuration.
    #[serde(default)]
    pub iceberg: IcebergApiConfig,

    /// Unity Catalog OSS parity facade configuration.
    #[serde(default)]
    pub unity_catalog: UnityCatalogApiConfig,

    /// Operator-approved event streams in authenticated Workspace scopes.
    #[serde(default)]
    pub event_streams: arco_uc::EventStreamBindings,
    /// Approved hourly usage destinations and transforms.
    #[serde(default)]
    pub usage_bindings: arco_uc::UsageBindings,

    /// Serve only governed catalog discovery and pinned table reads.
    #[serde(default)]
    pub governed_catalog_read: Option<GovernedCatalogReadConfig>,

    /// Optional exact synthetic metastore root bound to `control/v1`.
    ///
    /// Every other root remains on the legacy authority. Wildcards and lists
    /// are deliberately unsupported for the first hard-cut pilot.
    #[serde(default)]
    pub catalog_control_v1_root: Option<ControlV1CatalogRootConfig>,

    /// Metastore whose catalog create and get this server reads and writes in
    /// an indexed root. Such a server exposes no other data route.
    #[serde(default)]
    pub indexed_catalog: Option<IndexedCatalogConfig>,

    /// Require the tenant's indexed identity authority on this server.
    #[serde(default)]
    pub indexed_tenant_identity: bool,

    /// Group catalog creates in a bounded queue on the tenant-bound server.
    #[serde(default)]
    pub indexed_catalog_queue: bool,

    /// Base64-encoded 32-byte key that seals control catalog list cursors.
    ///
    /// Required whenever the pilot root is configured. Private deployment
    /// tooling must supply the same secret to every replica and restart.
    #[serde(default, skip_serializing)]
    pub catalog_control_v1_cursor_key: Option<ControlV1CursorKeyConfig>,

    /// Wall-clock budget, in milliseconds, of the `control/v1` conflict retry
    /// loops, after which a contended write is refused with a retryable 503.
    ///
    /// Unset keeps the default of 1500. Must be above zero and at most 30000,
    /// and is refused without a configured pilot root.
    #[serde(default)]
    pub catalog_control_v1_conflict_budget_ms: Option<u64>,

    /// Audit configuration for security event logging.
    #[serde(default)]
    pub audit: AuditConfig,

    /// Stale timeout for idempotency markers in seconds.
    ///
    /// In-progress idempotency markers older than this timeout can be taken over
    /// by a new request. This prevents stuck requests from blocking retries.
    ///
    /// Default: 300 (5 minutes).
    #[serde(default = "default_idempotency_stale_timeout_secs")]
    pub idempotency_stale_timeout_secs: u64,

    /// Maximum past clock skew, in seconds, for newly admitted orchestration event IDs.
    /// The supported range is 1 to 300 seconds; the default is 300.
    #[serde(default = "default_orchestration_event_id_max_skew_secs")]
    pub orchestration_event_id_max_skew_secs: u64,

    /// Maximum future clock skew, in seconds, for newly admitted orchestration event IDs.
    /// The supported range is 1 to 29 seconds; the default is 10.
    #[serde(default = "default_orchestration_event_id_max_future_skew_secs")]
    pub orchestration_event_id_max_future_skew_secs: u64,

    /// Largest task output, in bytes, that `PUT /api/v1/tasks/{taskId}/output`
    /// accepts. Larger bodies are refused with `413` before they are buffered.
    ///
    /// Default: 4 MiB, which fits behind the narrowest common serverless front
    /// door. Range: 1 byte to 256 MiB, the version-1 publication verification
    /// limit. Raise it only as far as every proxy in front of the API accepts.
    #[serde(default = "default_task_output_max_bytes")]
    pub task_output_max_bytes: u64,

    /// Largest number of task output uploads and task input reads one API
    /// process serves at once; both share one pool of permits. Further
    /// requests get `503` with `Retry-After` until a permit frees.
    ///
    /// Each transfer holds the buffered file and up to one 8 MiB range, so
    /// plan for roughly
    /// `(max(task_output_max_bytes, task_input_max_bytes) + 8 MiB) x` this value
    /// of process memory (96 MiB at the defaults), before buffer and adapter
    /// overheads. Default: 8. Range: 1 to 1024.
    #[serde(default = "default_task_output_max_concurrent_uploads")]
    pub task_output_max_concurrent_uploads: usize,

    /// Largest upstream output, in bytes, that
    /// `GET /api/v1/tasks/{taskId}/inputs/{inputName}` serves. A larger
    /// verified publication is refused with `413` before any of it is read.
    ///
    /// Default: 4 MiB, which fits the response limit of the narrowest common
    /// serverless front door. Range: 1 byte to 256 MiB, the version-1
    /// publication verification limit. Raise it only as far as every proxy in
    /// front of the API returns.
    #[serde(default = "default_task_input_max_bytes")]
    pub task_input_max_bytes: u64,

    /// Concurrent task log uploads per API process, independent of task output uploads.
    /// Default: 2. Range: 1 to 32. Further uploads get `503` with `Retry-After`.
    #[serde(default = "default_task_log_max_concurrent_uploads")]
    pub task_log_max_concurrent_uploads: usize,

    /// Enable the operator-only control-store endpoints at
    /// `/internal/control-store/*`.
    ///
    /// Default off. These are Phase 4/5 operator surfaces, not tenant-facing
    /// routes; when disabled the routes are not mounted at all, so they 404.
    ///
    /// They live in this service because platform IAM makes `arco-api` the
    /// sole writer of the `control/` object prefix — no other service
    /// account may mutate it, so no other service can host them.
    ///
    /// Enabling the routes is not enough to use them: every request must also
    /// carry the operator authority named by
    /// [`Self::control_store_operator_group`], which is unset by default.
    #[serde(default)]
    pub control_store_operator_endpoints: bool,

    /// Group membership a verified principal must carry to invoke the
    /// operator-only control-store endpoints.
    ///
    /// The value names a group in the principal's verified groups claim (JWT
    /// `groups` by default, see [`JwtConfig::groups_claim`]). Authentication
    /// alone is **not** authorization here: the outbox endpoint can drain
    /// events without projecting them, transfer the single-consumer binding,
    /// and trim source records, so an ordinary tenant principal reaching the
    /// route must be refused.
    ///
    /// `None` (the default) means no operator authority is configured, and
    /// the endpoints **fail closed**: they answer `403` for every caller
    /// rather than falling back to plain authentication. Turning the flag on
    /// without naming a group therefore opens nothing.
    #[serde(default)]
    pub control_store_operator_group: Option<String>,
}

const MIN_IDEMPOTENCY_STALE_TIMEOUT_SECS: u64 = 10;
const MAX_IDEMPOTENCY_STALE_TIMEOUT_SECS: u64 = 3600; // 1 hour max

fn default_idempotency_stale_timeout_secs() -> u64 {
    300 // 5 minutes, matching arco_catalog::idempotency::DEFAULT_STALE_TIMEOUT
}

const MAX_ORCHESTRATION_EVENT_ID_FUTURE_SKEW_SECS: u64 = 29;

const fn default_orchestration_event_id_max_future_skew_secs() -> u64 {
    10
}

const fn default_orchestration_event_id_max_skew_secs() -> u64 {
    300
}

const fn default_task_output_max_bytes() -> u64 {
    arco_flow::orchestration::callbacks::DEFAULT_TASK_OUTPUT_MAX_BYTES
}

const fn default_task_output_max_concurrent_uploads() -> usize {
    arco_flow::orchestration::callbacks::DEFAULT_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS
}

const fn default_task_input_max_bytes() -> u64 {
    arco_flow::orchestration::callbacks::DEFAULT_TASK_INPUT_MAX_BYTES
}

fn validate_task_input_max_bytes(bytes: u64) -> Result<u64> {
    let max = arco_flow::orchestration::callbacks::MAX_TASK_INPUT_BYTES;
    if bytes == 0 || bytes > max {
        return Err(Error::InvalidInput(format!(
            "ARCO_FLOW_TASK_INPUT_MAX_BYTES must be between 1 and {max}"
        )));
    }
    Ok(bytes)
}

const MAX_TASK_LOG_CONCURRENT_UPLOADS: usize = 32;

const fn default_task_log_max_concurrent_uploads() -> usize {
    2
}

fn validate_task_log_max_concurrent_uploads(uploads: usize) -> Result<usize> {
    if !(1..=MAX_TASK_LOG_CONCURRENT_UPLOADS).contains(&uploads) {
        return Err(Error::InvalidInput(format!(
            "ARCO_FLOW_TASK_LOG_MAX_CONCURRENT_UPLOADS must be between 1 and {MAX_TASK_LOG_CONCURRENT_UPLOADS}"
        )));
    }
    Ok(uploads)
}

fn validate_task_output_max_concurrent_uploads(uploads: usize) -> Result<usize> {
    let max = arco_flow::orchestration::callbacks::MAX_TASK_OUTPUT_CONCURRENT_UPLOADS;
    if uploads == 0 || uploads > max {
        return Err(Error::InvalidInput(format!(
            "ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS must be between 1 and {max}"
        )));
    }
    Ok(uploads)
}

fn validate_task_output_max_bytes(bytes: u64) -> Result<u64> {
    let max = arco_flow::orchestration::callbacks::MAX_TASK_OUTPUT_BYTES;
    if bytes == 0 || bytes > max {
        return Err(Error::InvalidInput(format!(
            "ARCO_FLOW_TASK_OUTPUT_MAX_BYTES must be between 1 and {max}"
        )));
    }
    Ok(bytes)
}

/// Audit configuration for security event logging.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AuditConfig {
    /// HMAC key for pseudonymizing actor identifiers (base64-encoded).
    ///
    /// When set, actor IDs are hashed using HMAC-SHA256 with this key,
    /// providing stronger pseudonymization than plain SHA-256.
    /// Recommended: 32+ bytes of cryptographically random data.
    ///
    /// If unset, plain SHA-256 is used (less secure, vulnerable to
    /// dictionary attacks if logs leak).
    #[serde(skip_serializing)]
    pub actor_hmac_key: Option<Redacted<String>>,

    #[serde(skip)]
    actor_hmac_key_bytes: Option<Redacted<Arc<[u8]>>>,

    #[serde(skip)]
    actor_hmac_key_invalid: bool,
}

impl AuditConfig {
    pub(crate) fn prepare(&mut self) {
        self.actor_hmac_key_bytes = None;
        self.actor_hmac_key_invalid = false;

        let Some(key_b64) = self.actor_hmac_key.as_ref().map(Redacted::expose_str) else {
            return;
        };

        match STANDARD.decode(key_b64) {
            Ok(key) => {
                self.actor_hmac_key_bytes = Some(Redacted::new(Arc::from(key)));
            }
            Err(_) => {
                self.actor_hmac_key_invalid = true;
            }
        }
    }

    pub(crate) fn actor_hmac_key_bytes(&self) -> Option<&[u8]> {
        self.actor_hmac_key_bytes
            .as_ref()
            .map(|key| key.expose().as_ref())
    }

    pub(crate) const fn actor_hmac_key_invalid(&self) -> bool {
        self.actor_hmac_key_invalid
    }
}

/// CORS configuration for browser-based access.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CorsConfig {
    /// Allowed origins. Use `["*"]` to allow all origins (development only).
    /// Empty list disables CORS entirely.
    pub allowed_origins: Vec<String>,

    /// Max age for preflight cache (seconds).
    pub max_age_seconds: u64,
}

impl Default for CorsConfig {
    fn default() -> Self {
        Self {
            // Default: disabled (secure-by-default).
            // Set to `["*"]` for local development, or explicit origins for production.
            allowed_origins: Vec::new(),
            max_age_seconds: 3600, // 1 hour
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            http_port: 8080,
            grpc_port: 9090,
            bind_ip: default_bind_ip(),
            worker_pull_pilot_path: None,
            metrics_secret: None,
            debug: false,
            posture: Posture::Dev,
            cors: CorsConfig::default(),
            jwt: JwtConfig::default(),
            task_token: TaskTokenConfig::default(),
            rate_limit: RateLimitConfig::default(),
            storage: StorageConfig::default(),
            compactor_url: None,
            compactor_auth: CompactorAuthConfig::default(),
            orchestration_compactor_url: None,
            run_key_fingerprint_cutoff: None,
            partition_time_string_cutoff: None,
            code_version: None,
            iceberg: IcebergApiConfig::default(),
            unity_catalog: UnityCatalogApiConfig::default(),
            event_streams: arco_uc::EventStreamBindings::default(),
            usage_bindings: arco_uc::UsageBindings::default(),
            governed_catalog_read: None,
            catalog_control_v1_root: None,
            indexed_catalog: None,
            indexed_tenant_identity: false,
            indexed_catalog_queue: false,
            catalog_control_v1_cursor_key: None,
            catalog_control_v1_conflict_budget_ms: None,
            audit: AuditConfig::default(),
            idempotency_stale_timeout_secs: default_idempotency_stale_timeout_secs(),
            orchestration_event_id_max_skew_secs: default_orchestration_event_id_max_skew_secs(),
            orchestration_event_id_max_future_skew_secs:
                default_orchestration_event_id_max_future_skew_secs(),
            task_output_max_bytes: default_task_output_max_bytes(),
            task_output_max_concurrent_uploads: default_task_output_max_concurrent_uploads(),
            task_input_max_bytes: default_task_input_max_bytes(),
            task_log_max_concurrent_uploads: default_task_log_max_concurrent_uploads(),
            control_store_operator_endpoints: false,
            control_store_operator_group: None,
        }
    }
}

const fn default_bind_ip() -> std::net::IpAddr {
    std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)
}

/// The ready indexed allocation that `ARCO_INDEXED_CATALOG` binds.
///
/// The catalog bucket is the server's own storage bucket.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IndexedCatalogConfig {
    /// Tenant that owns the metastore.
    pub tenant_id: String,
    /// Workspace whose callers are served.
    pub workspace_id: String,
    /// Metastore to serve. It must equal the workspace ID for now.
    pub metastore_id: String,
    /// Independent bucket that holds the allocation record.
    pub registry_bucket: String,
    /// Operation ID the metastore was provisioned with.
    pub operation_id: uuid::Uuid,
}

/// Exact synthetic tenant/workspace root selected for the `control/v1` pilot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ControlV1CatalogRootConfig {
    /// Exact tenant identifier; wildcard syntax is not accepted.
    pub tenant_id: String,
    /// Exact workspace identifier; wildcard syntax is not accepted.
    pub workspace_id: String,
}

/// Redacted deployment-stable key used only for sealed control list cursors.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct ControlV1CursorKeyConfig(Redacted<String>);

impl ControlV1CursorKeyConfig {
    /// Wraps one base64-encoded key without exposing it through debug output.
    #[must_use]
    pub fn new(encoded: impl Into<String>) -> Self {
        Self(Redacted::new(encoded.into()))
    }

    fn decode(&self) -> Result<[u8; 32]> {
        let bytes = STANDARD.decode(self.0.expose_str()).map_err(|_| {
            Error::InvalidInput("ARCO_CATALOG_CONTROL_V1_CURSOR_KEY must be base64".to_string())
        })?;
        bytes.try_into().map_err(|_| {
            Error::InvalidInput(
                "ARCO_CATALOG_CONTROL_V1_CURSOR_KEY must decode to exactly 32 bytes".to_string(),
            )
        })
    }
}

/// Configuration for the Iceberg REST Catalog API.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct IcebergApiConfig {
    /// Enable Iceberg REST endpoints at `/iceberg/v1/*`.
    #[serde(default)]
    pub enabled: bool,
    /// Catalog prefix advertised in `/v1/config`.
    #[serde(default = "default_iceberg_prefix")]
    pub prefix: String,
    /// Namespace separator advertised in `/v1/config` (URL-encoded).
    #[serde(default = "default_namespace_separator")]
    pub namespace_separator: String,
    /// Enable write endpoints (Phase B+).
    #[serde(default)]
    pub allow_write: bool,
    /// Enable namespace create/delete endpoints.
    #[serde(default)]
    pub allow_namespace_crud: bool,
    /// Enable table create/drop/register endpoints.
    #[serde(default)]
    pub allow_table_crud: bool,
    /// Enable multi-table atomic transactions (ICE-7).
    #[serde(default)]
    pub allow_multi_table_transactions: bool,
    /// Optional concurrency limit for Iceberg handlers.
    #[serde(default)]
    pub concurrency_limit: Option<usize>,
    /// Enable credential vending for GCS storage access.
    #[serde(default)]
    pub enable_credential_vending: bool,
}

fn default_iceberg_prefix() -> String {
    "arco".to_string()
}

fn default_namespace_separator() -> String {
    "%1F".to_string()
}

impl Default for IcebergApiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            prefix: default_iceberg_prefix(),
            namespace_separator: default_namespace_separator(),
            allow_write: false,
            allow_namespace_crud: false,
            allow_table_crud: false,
            allow_multi_table_transactions: false,
            concurrency_limit: None,
            enable_credential_vending: false,
        }
    }
}

impl IcebergApiConfig {
    /// Converts to the arco-iceberg crate's config type.
    #[must_use]
    pub fn to_iceberg_config(&self) -> arco_iceberg::IcebergConfig {
        arco_iceberg::IcebergConfig {
            prefix: self.prefix.clone(),
            namespace_separator: self.namespace_separator.clone(),
            idempotency_key_lifetime: Some("PT1H".to_string()),
            allow_write: self.allow_write,
            allow_namespace_crud: self.allow_namespace_crud,
            allow_table_crud: self.allow_table_crud,
            allow_multi_table_transactions: self.allow_multi_table_transactions,
            request_timeout: None,
            concurrency_limit: self.concurrency_limit,
        }
    }
}

/// Configuration for the Unity Catalog OSS parity facade.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnityCatalogApiConfig {
    /// Enable Unity Catalog facade endpoints.
    #[serde(default)]
    pub enabled: bool,

    /// Enable the bounded Arco-native table-read extension.
    #[serde(default)]
    pub table_reads_enabled: bool,

    /// Operator-approved activity table UUIDs keyed by `tenant/workspace`.
    #[serde(default)]
    pub activity_tables: arco_uc::state::ActivityTableBindings,

    /// Optional, exclusive AWS S3 table READ session binding.
    #[serde(default)]
    pub s3_table_read: Option<arco_uc::s3_table_read::S3TableReadBinding>,

    /// Mount prefix for UC endpoints (must start with `/`).
    #[serde(default = "default_unity_catalog_mount_prefix")]
    pub mount_prefix: String,
}

fn default_unity_catalog_mount_prefix() -> String {
    // Matches the Unity Catalog OSS OpenAPI `servers.url` base path.
    "/api/2.1/unity-catalog".to_string()
}

impl Default for UnityCatalogApiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            table_reads_enabled: false,
            activity_tables: arco_uc::state::ActivityTableBindings::default(),
            s3_table_read: None,
            mount_prefix: default_unity_catalog_mount_prefix(),
        }
    }
}

/// Storage configuration for the API server.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Object storage bucket or Azure container name (e.g., `my-bucket`,
    /// `gs://my-bucket`, `s3://my-bucket`, `az://my-container`).
    ///
    /// In GCS deployments this is injected via Terraform as `ARCO_STORAGE_BUCKET`.
    #[serde(default)]
    pub bucket: Option<String>,
    /// Approved S3 bucket and prefix for Arco-owned managed Delta allocations.
    #[serde(default)]
    pub managed_delta_root: Option<String>,
}

/// Reads the indexed metastore that `ARCO_INDEXED_CATALOG` names, if it is set.
///
/// # Errors
///
/// Returns an error if the value is not a valid binding.
pub fn indexed_catalog_from_env() -> Result<Option<IndexedCatalogConfig>> {
    std::env::var_os("ARCO_INDEXED_CATALOG")
        .map(|value| parse_indexed_catalog(&value))
        .transpose()
}

impl Config {
    pub(crate) fn validate_indexed_flags(&self) -> Result<()> {
        if self.indexed_catalog_queue && !self.indexed_tenant_identity {
            return Err(Error::InvalidInput(
                "ARCO_INDEXED_CATALOG_QUEUE requires ARCO_INDEXED_TENANT_IDENTITY=true".into(),
            ));
        }
        if self.indexed_tenant_identity && self.indexed_catalog.is_none() {
            return Err(Error::InvalidInput(
                "indexed tenant identity requires ARCO_INDEXED_CATALOG".into(),
            ));
        }
        Ok(())
    }

    /// Loads configuration from environment variables.
    ///
    /// This is the canonical runtime configuration path for Cloud Run deployments.
    ///
    /// Supported env vars:
    /// - `ARCO_HTTP_PORT`
    /// - `ARCO_BIND_IP`
    /// - `ARCO_FLOW_WORKER_PULL_PILOT_PATH`
    /// - `ARCO_GRPC_PORT`
    /// - `ARCO_METRICS_SECRET`
    /// - `ARCO_DEBUG`
    /// - `ARCO_ENVIRONMENT`
    /// - `ARCO_API_PUBLIC`
    /// - `ARCO_CORS_ALLOWED_ORIGINS` (comma-separated, or `*`)
    /// - `ARCO_CORS_MAX_AGE_SECONDS`
    /// - `ARCO_JWT_SECRET`, or `ARCO_JWT_SECRET_FILE` naming a file that holds it
    /// - `ARCO_JWT_PUBLIC_KEY_PEM`
    /// - `ARCO_JWT_PUBLIC_KEY_PATH`
    /// - `ARCO_JWT_ISSUER`
    /// - `ARCO_JWT_AUDIENCE`
    /// - `ARCO_JWT_TENANT_CLAIM`
    /// - `ARCO_JWT_WORKSPACE_CLAIM`
    /// - `ARCO_JWT_USER_CLAIM`
    /// - `ARCO_JWT_GROUPS_CLAIM`
    /// - `ARCO_TASK_TOKEN_SECRET`, or `ARCO_TASK_TOKEN_SECRET_FILE` naming a file that holds it
    /// - `ARCO_TASK_TOKEN_ISSUER`
    /// - `ARCO_TASK_TOKEN_AUDIENCE`
    /// - `ARCO_TASK_TOKEN_TTL_SECS`
    /// - `ARCO_STORAGE_BUCKET`
    /// - `ARCO_MANAGED_DELTA_ROOT`
    /// - `ARCO_COMPACTOR_URL`
    /// - `ARCO_COMPACTOR_AUTH_MODE` (`none` | `static_bearer` | `gcp_id_token`)
    /// - `ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN`
    /// - `ARCO_COMPACTOR_AUTH_AUDIENCE`
    /// - `ARCO_COMPACTOR_GCP_METADATA_URL`
    /// - `ARCO_ORCH_COMPACTOR_URL`
    /// - `ARCO_RUN_KEY_FINGERPRINT_CUTOFF` (RFC3339, e.g. "2025-01-01T00:00:00Z")
    /// - `ARCO_PARTITION_TIME_STRING_CUTOFF` (RFC3339, e.g. "2025-01-01T00:00:00Z")
    /// - `ARCO_CODE_VERSION`
    /// - `ARCO_ICEBERG_ENABLED`
    /// - `ARCO_ICEBERG_PREFIX`
    /// - `ARCO_ICEBERG_NAMESPACE_SEPARATOR`
    /// - `ARCO_ICEBERG_ALLOW_WRITE`
    /// - `ARCO_ICEBERG_ALLOW_NAMESPACE_CRUD`
    /// - `ARCO_ICEBERG_ALLOW_TABLE_CRUD`
    /// - `ARCO_ICEBERG_ALLOW_MULTI_TABLE_TRANSACTIONS`
    /// - `ARCO_ICEBERG_CONCURRENCY_LIMIT`
    /// - `ARCO_ICEBERG_ENABLE_CREDENTIAL_VENDING`
    /// - `ARCO_UNITY_CATALOG_ENABLED`
    /// - `ARCO_UNITY_CATALOG_TABLE_READS_ENABLED`
    /// - `ARCO_ACTIVITY_TABLE_BINDINGS`
    /// - `ARCO_EVENT_STREAM_BINDINGS`
    /// - `ARCO_USAGE_TABLE_BINDINGS`
    /// - `ARCO_UNITY_CATALOG_MOUNT_PREFIX`
    /// - `ARCO_GOVERNED_CATALOG_READ` (JSON object with `tenant_id`, `workspace_id` and `table_ids`)
    /// - `ARCO_INDEXED_CATALOG` (one indexed metastore binding)
    /// - `ARCO_INDEXED_TENANT_IDENTITY` (default false)
    /// - `ARCO_INDEXED_CATALOG_QUEUE` (default false, requires indexed tenant identity)
    /// - `ARCO_CATALOG_CONTROL_V1_TENANT_ID`
    /// - `ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID`
    /// - `ARCO_CATALOG_CONTROL_V1_CURSOR_KEY`
    /// - `ARCO_CATALOG_CONTROL_V1_CONFLICT_BUDGET_MS` (optional)
    /// - `ARCO_AUDIT_ACTOR_HMAC_KEY`
    /// - `ARCO_IDEMPOTENCY_STALE_TIMEOUT_SECS` (10-3600, default: 300)
    /// - `ARCO_ORCHESTRATION_EVENT_ID_MAX_SKEW_SECS` (past, 1–300, default: 300)
    /// - `ARCO_ORCHESTRATION_EVENT_ID_MAX_FUTURE_SKEW_SECS` (1–29, default: 10)
    /// - `ARCO_FLOW_TASK_OUTPUT_MAX_BYTES` (1-268435456, default: 4194304)
    /// - `ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS` (1-1024, default: 8)
    /// - `ARCO_FLOW_TASK_INPUT_MAX_BYTES` (1-268435456, default: 4194304)
    ///
    /// JWTs must include tenant/workspace/user claims. The user claim defaults
    /// to `sub` unless overridden via `ARCO_JWT_USER_CLAIM`.
    ///
    /// # Errors
    ///
    /// Returns an error if any environment variable is present but cannot be parsed.
    #[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
    pub fn from_env() -> Result<Self> {
        let mut config = Self::default();

        if let Some(seconds) = env_u64("ARCO_ORCHESTRATION_EVENT_ID_MAX_SKEW_SECS")? {
            if !(1..=300).contains(&seconds) {
                return Err(Error::InvalidInput(
                    "ARCO_ORCHESTRATION_EVENT_ID_MAX_SKEW_SECS must be between 1 and 300".into(),
                ));
            }
            config.orchestration_event_id_max_skew_secs = seconds;
        }

        if let Some(seconds) = env_u64("ARCO_ORCHESTRATION_EVENT_ID_MAX_FUTURE_SKEW_SECS")? {
            if !(1..=MAX_ORCHESTRATION_EVENT_ID_FUTURE_SKEW_SECS).contains(&seconds) {
                return Err(Error::InvalidInput(
                    "ARCO_ORCHESTRATION_EVENT_ID_MAX_FUTURE_SKEW_SECS must be between 1 and 29"
                        .into(),
                ));
            }
            config.orchestration_event_id_max_future_skew_secs = seconds;
        }

        if let Some(port) = env_u16("ARCO_HTTP_PORT")? {
            config.http_port = port;
        }
        if let Some(port) = env_u16("ARCO_GRPC_PORT")? {
            config.grpc_port = port;
        }
        if let Some(ip) = env_string("ARCO_BIND_IP") {
            config.bind_ip = ip
                .parse()
                .map_err(|_| Error::InvalidInput("ARCO_BIND_IP must be an IP address".into()))?;
        }
        config.worker_pull_pilot_path =
            std::env::var_os("ARCO_FLOW_WORKER_PULL_PILOT_PATH").map(std::path::PathBuf::from);
        config.metrics_secret = env_string("ARCO_METRICS_SECRET").map(Redacted::new);
        if let Some(debug) = env_bool("ARCO_DEBUG")? {
            config.debug = debug;
        }

        config.posture = posture_from_env()?;

        if let Some(origins) = env_string("ARCO_CORS_ALLOWED_ORIGINS") {
            config.cors.allowed_origins = parse_cors_allowed_origins(&origins);
        }
        if let Some(max_age) = env_u64("ARCO_CORS_MAX_AGE_SECONDS")? {
            config.cors.max_age_seconds = max_age;
        }

        if let Some(secret) = env_secret("ARCO_JWT_SECRET")? {
            config.jwt.hs256_secret = Some(secret.into());
        }
        if let Some(pem) = env_string("ARCO_JWT_PUBLIC_KEY_PEM") {
            config.jwt.rs256_public_key_pem = Some(normalize_pem(&pem).into());
        }
        if let Some(path) = env_string("ARCO_JWT_PUBLIC_KEY_PATH") {
            if config.jwt.rs256_public_key_pem.is_some() {
                return Err(Error::InvalidInput(
                    "ARCO_JWT_PUBLIC_KEY_PATH cannot be set with ARCO_JWT_PUBLIC_KEY_PEM"
                        .to_string(),
                ));
            }
            let pem = std::fs::read_to_string(&path).map_err(|e| {
                Error::InvalidInput(format!(
                    "ARCO_JWT_PUBLIC_KEY_PATH failed to read {path}: {e}"
                ))
            })?;
            config.jwt.rs256_public_key_pem = Some(normalize_pem(&pem).into());
        }
        if let Some(issuer) = env_string("ARCO_JWT_ISSUER") {
            config.jwt.issuer = Some(issuer);
        }
        if let Some(audience) = env_string("ARCO_JWT_AUDIENCE") {
            config.jwt.audience = Some(audience);
        }
        if let Some(claim) = env_string("ARCO_JWT_TENANT_CLAIM") {
            config.jwt.tenant_claim = claim;
        }
        if let Some(claim) = env_string("ARCO_JWT_WORKSPACE_CLAIM") {
            config.jwt.workspace_claim = claim;
        }
        if let Some(claim) = env_string("ARCO_JWT_USER_CLAIM") {
            config.jwt.user_claim = claim;
        }
        if let Some(claim) = env_string("ARCO_JWT_GROUPS_CLAIM") {
            config.jwt.groups_claim = claim;
        }
        if let Some(secret) = env_secret("ARCO_TASK_TOKEN_SECRET")? {
            config.task_token.hs256_secret = secret.into();
        }
        if let Some(issuer) = env_string("ARCO_TASK_TOKEN_ISSUER") {
            config.task_token.issuer = Some(issuer);
        }
        if let Some(audience) = env_string("ARCO_TASK_TOKEN_AUDIENCE") {
            config.task_token.audience = Some(audience);
        }
        if let Some(ttl) = env_u64("ARCO_TASK_TOKEN_TTL_SECS")? {
            if ttl == 0 {
                return Err(Error::InvalidInput(
                    "ARCO_TASK_TOKEN_TTL_SECS must be greater than 0".to_string(),
                ));
            }
            if ttl > MAX_TASK_TOKEN_TTL_SECONDS {
                return Err(Error::InvalidInput(format!(
                    "ARCO_TASK_TOKEN_TTL_SECS must be at most {MAX_TASK_TOKEN_TTL_SECONDS}"
                )));
            }
            config.task_token.ttl_seconds = ttl;
        }

        if let Some(bucket) = env_string("ARCO_STORAGE_BUCKET") {
            config.storage.bucket = Some(bucket);
        }
        config.storage.managed_delta_root = env_string("ARCO_MANAGED_DELTA_ROOT");
        if let Some(url) = env_string("ARCO_COMPACTOR_URL") {
            config.compactor_url = Some(url.into());
        }
        if let Some(mode) = env_string("ARCO_COMPACTOR_AUTH_MODE") {
            config.compactor_auth.mode =
                parse_compactor_auth_mode("ARCO_COMPACTOR_AUTH_MODE", &mode)?;
        }
        if let Some(token) = env_string("ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN") {
            config.compactor_auth.static_bearer_token = Some(token.into());
        }
        if let Some(audience) = env_string("ARCO_COMPACTOR_AUTH_AUDIENCE") {
            config.compactor_auth.audience = Some(audience);
        }
        if let Some(metadata_url) = env_string("ARCO_COMPACTOR_GCP_METADATA_URL") {
            config.compactor_auth.metadata_url = Some(metadata_url.into());
        }
        if let Some(url) = env_string("ARCO_ORCH_COMPACTOR_URL") {
            config.orchestration_compactor_url = Some(url.into());
        }
        if let Some(cutoff) = env_datetime("ARCO_RUN_KEY_FINGERPRINT_CUTOFF")? {
            config.run_key_fingerprint_cutoff = Some(cutoff);
        }
        if let Some(cutoff) =
            arco_flow::orchestration::interim_manifest_planning::parse_partition_time_string_cutoff(
            )
            .map_err(|error| Error::InvalidInput(error.to_string()))?
        {
            config.partition_time_string_cutoff = Some(cutoff);
        }
        if let Some(code_version) = env_string("ARCO_CODE_VERSION") {
            config.code_version = Some(code_version);
        }

        // Iceberg configuration
        if let Some(enabled) = env_bool("ARCO_ICEBERG_ENABLED")? {
            config.iceberg.enabled = enabled;
        }
        if let Some(prefix) = env_string("ARCO_ICEBERG_PREFIX") {
            config.iceberg.prefix = prefix;
        }
        if let Some(separator) = env_string("ARCO_ICEBERG_NAMESPACE_SEPARATOR") {
            config.iceberg.namespace_separator = separator;
        }
        if let Some(allow_write) = env_bool("ARCO_ICEBERG_ALLOW_WRITE")? {
            config.iceberg.allow_write = allow_write;
        }
        if let Some(allow_crud) = env_bool("ARCO_ICEBERG_ALLOW_NAMESPACE_CRUD")? {
            config.iceberg.allow_namespace_crud = allow_crud;
        }
        if let Some(allow_table_crud) = env_bool("ARCO_ICEBERG_ALLOW_TABLE_CRUD")? {
            config.iceberg.allow_table_crud = allow_table_crud;
        }
        if let Some(allow_multi_table_tx) = env_bool("ARCO_ICEBERG_ALLOW_MULTI_TABLE_TRANSACTIONS")?
        {
            config.iceberg.allow_multi_table_transactions = allow_multi_table_tx;
        }
        if let Some(limit) = env_usize("ARCO_ICEBERG_CONCURRENCY_LIMIT")? {
            config.iceberg.concurrency_limit = Some(limit);
        }
        if let Some(enable) = env_bool("ARCO_ICEBERG_ENABLE_CREDENTIAL_VENDING")? {
            config.iceberg.enable_credential_vending = enable;
        }

        // Unity Catalog facade configuration
        if let Some(enabled) = env_bool("ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS")? {
            config.control_store_operator_endpoints = enabled;
        }
        if let Some(group) = env_string("ARCO_CONTROL_STORE_OPERATOR_GROUP") {
            config.control_store_operator_group = Some(group);
        }
        if let Some(enabled) = env_bool("ARCO_UNITY_CATALOG_ENABLED")? {
            config.unity_catalog.enabled = enabled;
        }
        if let Some(enabled) = env_bool("ARCO_UNITY_CATALOG_TABLE_READS_ENABLED")? {
            config.unity_catalog.table_reads_enabled = enabled;
        }
        if let Some(bindings) = env_string("ARCO_ACTIVITY_TABLE_BINDINGS") {
            config.unity_catalog.activity_tables =
                serde_json::from_str(&bindings).map_err(|_| {
                    Error::InvalidInput(
                        "ARCO_ACTIVITY_TABLE_BINDINGS must map tenant/workspace to table UUIDs"
                            .to_string(),
                    )
                })?;
        }
        if let Some(bindings) = env_string("ARCO_EVENT_STREAM_BINDINGS") {
            config.event_streams = serde_json::from_str(&bindings).map_err(|error| {
                Error::InvalidInput(format!("invalid ARCO_EVENT_STREAM_BINDINGS: {error}"))
            })?;
        }
        if let Some(bindings) = env_string("ARCO_USAGE_TABLE_BINDINGS") {
            config.usage_bindings = serde_json::from_str(&bindings).map_err(|error| {
                Error::InvalidInput(format!("invalid ARCO_USAGE_TABLE_BINDINGS: {error}"))
            })?;
        }
        if let Some(binding) = env_string("ARCO_UC_S3_TABLE_READ_BINDING") {
            config.unity_catalog.s3_table_read =
                Some(serde_json::from_str(&binding).map_err(|_| {
                    Error::InvalidInput("invalid ARCO_UC_S3_TABLE_READ_BINDING".to_string())
                })?);
        }
        if let Some(prefix) = env_string("ARCO_UNITY_CATALOG_MOUNT_PREFIX") {
            config.unity_catalog.mount_prefix = prefix;
        }
        match std::env::var("ARCO_GOVERNED_CATALOG_READ") {
            Ok(value) => {
                config.governed_catalog_read =
                    Some(serde_json::from_str(&value).map_err(|_| {
                        Error::InvalidInput(
                            "ARCO_GOVERNED_CATALOG_READ must be a profile object".to_string(),
                        )
                    })?);
            }
            Err(std::env::VarError::NotPresent) => {}
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(Error::InvalidInput(
                    "ARCO_GOVERNED_CATALOG_READ must be valid UTF-8".to_string(),
                ));
            }
        }

        config.indexed_catalog = indexed_catalog_from_env()?;
        config.indexed_tenant_identity = indexed_tenant_identity_from_env()?;
        config.indexed_catalog_queue = indexed_flag_from_env("ARCO_INDEXED_CATALOG_QUEUE")?;
        config.validate_indexed_flags()?;

        let control_tenant = env_string("ARCO_CATALOG_CONTROL_V1_TENANT_ID");
        let control_workspace = env_string("ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID");
        config.catalog_control_v1_root = match (control_tenant, control_workspace) {
            (None, None) => None,
            (Some(tenant_id), Some(workspace_id)) => Some(ControlV1CatalogRootConfig {
                tenant_id,
                workspace_id,
            }),
            _ => {
                return Err(Error::InvalidInput(
                    "ARCO_CATALOG_CONTROL_V1_TENANT_ID and ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID must be set together"
                        .to_string(),
                ));
            }
        };
        config.catalog_control_v1_cursor_key =
            env_string("ARCO_CATALOG_CONTROL_V1_CURSOR_KEY").map(ControlV1CursorKeyConfig::new);
        config.catalog_control_v1_conflict_budget_ms =
            env_u64("ARCO_CATALOG_CONTROL_V1_CONFLICT_BUDGET_MS")?;

        if let Some(key) = env_string("ARCO_AUDIT_ACTOR_HMAC_KEY") {
            config.audit.actor_hmac_key = Some(key.into());
        }

        if let Some(secs) = env_u64("ARCO_IDEMPOTENCY_STALE_TIMEOUT_SECS")? {
            if secs < MIN_IDEMPOTENCY_STALE_TIMEOUT_SECS {
                return Err(Error::InvalidInput(format!(
                    "ARCO_IDEMPOTENCY_STALE_TIMEOUT_SECS must be at least {MIN_IDEMPOTENCY_STALE_TIMEOUT_SECS} seconds"
                )));
            }
            if secs > MAX_IDEMPOTENCY_STALE_TIMEOUT_SECS {
                return Err(Error::InvalidInput(format!(
                    "ARCO_IDEMPOTENCY_STALE_TIMEOUT_SECS must be at most {MAX_IDEMPOTENCY_STALE_TIMEOUT_SECS} seconds"
                )));
            }
            config.idempotency_stale_timeout_secs = secs;
        }
        if let Some(bytes) = env_u64("ARCO_FLOW_TASK_OUTPUT_MAX_BYTES")? {
            config.task_output_max_bytes = validate_task_output_max_bytes(bytes)?;
        }
        if let Some(uploads) = env_usize("ARCO_FLOW_TASK_OUTPUT_MAX_CONCURRENT_UPLOADS")? {
            config.task_output_max_concurrent_uploads =
                validate_task_output_max_concurrent_uploads(uploads)?;
        }
        if let Some(bytes) = env_u64("ARCO_FLOW_TASK_INPUT_MAX_BYTES")? {
            config.task_input_max_bytes = validate_task_input_max_bytes(bytes)?;
        }

        if let Some(uploads) = env_usize("ARCO_FLOW_TASK_LOG_MAX_CONCURRENT_UPLOADS")? {
            config.task_log_max_concurrent_uploads =
                validate_task_log_max_concurrent_uploads(uploads)?;
        }

        if !config.unity_catalog.mount_prefix.starts_with('/') {
            return Err(Error::InvalidInput(
                "ARCO_UNITY_CATALOG_MOUNT_PREFIX must start with '/'".to_string(),
            ));
        }
        if config.unity_catalog.mount_prefix == "/" {
            return Err(Error::InvalidInput(
                "ARCO_UNITY_CATALOG_MOUNT_PREFIX cannot be '/' (would shadow /health, /ready, and other core endpoints)"
                    .to_string(),
            ));
        }
        if config.unity_catalog.mount_prefix.ends_with('/') {
            config.unity_catalog.mount_prefix = config
                .unity_catalog
                .mount_prefix
                .trim_end_matches('/')
                .to_string();
        }

        config.event_stream_bindings()?;
        Ok(config)
    }

    pub(crate) fn event_stream_bindings(&self) -> Result<arco_uc::EventStreamBindings> {
        let events = self
            .event_streams
            .with_activity_tables(&self.unity_catalog.activity_tables)
            .map_err(Error::InvalidInput)?;
        self.usage_bindings
            .validate_sources(&events)
            .map_err(|message| Error::InvalidInput(message.to_string()))?;
        Ok(events)
    }

    pub(crate) fn event_tables_in_scope<'a>(
        &'a self,
        tenant: &'a str,
        workspace: &'a str,
    ) -> impl Iterator<Item = uuid::Uuid> + 'a {
        self.event_streams.table_ids(tenant, workspace).chain(
            self.unity_catalog
                .activity_tables
                .resolve(tenant, workspace),
        )
    }

    /// Returns the effective task output upload cap in bytes.
    ///
    /// A deserialized configuration bypasses the environment validation, so
    /// the value is clamped into the supported range here as well.
    #[must_use]
    pub fn task_output_max_bytes(&self) -> u64 {
        self.task_output_max_bytes.clamp(
            1,
            arco_flow::orchestration::callbacks::MAX_TASK_OUTPUT_BYTES,
        )
    }

    /// Returns the effective task input read cap in bytes.
    ///
    /// Clamped into the supported range like [`Self::task_output_max_bytes`].
    #[must_use]
    pub fn task_input_max_bytes(&self) -> u64 {
        self.task_input_max_bytes
            .clamp(1, arco_flow::orchestration::callbacks::MAX_TASK_INPUT_BYTES)
    }

    /// Returns the effective bound on concurrent task output uploads and task
    /// input reads, which share one pool of permits.
    ///
    /// Clamped into the supported range like [`Self::task_output_max_bytes`].
    #[must_use]
    pub fn task_output_max_concurrent_uploads(&self) -> usize {
        self.task_output_max_concurrent_uploads.clamp(
            1,
            arco_flow::orchestration::callbacks::MAX_TASK_OUTPUT_CONCURRENT_UPLOADS,
        )
    }

    pub(crate) fn orchestration_event_id_window_ms(&self) -> (u64, u64) {
        (
            self.orchestration_event_id_max_skew_secs.clamp(1, 300) * 1000,
            self.orchestration_event_id_max_future_skew_secs
                .clamp(1, MAX_ORCHESTRATION_EVENT_ID_FUTURE_SKEW_SECS)
                * 1000,
        )
    }

    /// Returns the effective bound on concurrent task log uploads.
    #[must_use]
    pub fn task_log_max_concurrent_uploads(&self) -> usize {
        self.task_log_max_concurrent_uploads
            .clamp(1, MAX_TASK_LOG_CONCURRENT_UPLOADS)
    }

    /// Returns the idempotency stale timeout as a `chrono::Duration`.
    #[must_use]
    pub fn idempotency_stale_timeout(&self) -> chrono::Duration {
        let secs = self
            .idempotency_stale_timeout_secs
            .min(MAX_IDEMPOTENCY_STALE_TIMEOUT_SECS);
        chrono::Duration::seconds(i64::try_from(secs).unwrap_or(i64::MAX))
    }

    /// Builds the validated exact-root catalog authority registry.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid tenant/workspace scope. No wildcard or
    /// prefix binding form exists.
    pub fn catalog_authority_bindings(&self) -> Result<CatalogAuthorityBindings> {
        let bindings = self.catalog_authority_bindings_unbudgeted()?;
        match (
            self.catalog_control_v1_conflict_budget_ms,
            self.catalog_control_v1_root.as_ref(),
        ) {
            (None, _) => Ok(bindings),
            (Some(_), None) => Err(Error::InvalidInput(
                "ARCO_CATALOG_CONTROL_V1_CONFLICT_BUDGET_MS requires a control/v1 catalog root"
                    .to_string(),
            )),
            (Some(ms), Some(_)) => bindings
                .with_conflict_budget(std::time::Duration::from_millis(ms))
                .map_err(|error| Error::InvalidInput(error.to_string())),
        }
    }

    fn catalog_authority_bindings_unbudgeted(&self) -> Result<CatalogAuthorityBindings> {
        match (
            self.catalog_control_v1_root.as_ref(),
            self.catalog_control_v1_cursor_key.as_ref(),
        ) {
            (None, None) => CatalogAuthorityBindings::new(std::iter::empty::<
                CatalogAuthorityBinding,
            >()),
            (Some(root), Some(cursor_key)) => {
                let key = cursor_key.decode()?;
                CatalogAuthorityBindings::new_with_continuation_key(
                    [CatalogAuthorityBinding::control_v1(
                        &root.tenant_id,
                        &root.workspace_id,
                    )],
                    &key,
                )
            }
            (Some(_), None) => {
                return Err(Error::InvalidInput(
                    "ARCO_CATALOG_CONTROL_V1_CURSOR_KEY is required with the control/v1 catalog root"
                        .to_string(),
                ));
            }
            (None, Some(_)) => {
                return Err(Error::InvalidInput(
                    "ARCO_CATALOG_CONTROL_V1_CURSOR_KEY requires a control/v1 catalog root"
                        .to_string(),
                ));
            }
        }
        .map_err(|error| Error::InvalidInput(error.to_string()))
    }
}

fn posture_from_env() -> Result<Posture> {
    let environment = env_string("ARCO_ENVIRONMENT");
    let api_public = env_string("ARCO_API_PUBLIC");

    posture_from_env_values(environment.as_deref(), api_public.as_deref())
}

fn posture_from_env_values(environment: Option<&str>, api_public: Option<&str>) -> Result<Posture> {
    let environment = environment.ok_or_else(|| {
        Error::InvalidInput("ARCO_ENVIRONMENT is required (dev|staging|prod)".to_string())
    })?;
    let api_public = api_public.ok_or_else(|| {
        Error::InvalidInput("ARCO_API_PUBLIC is required (true/false)".to_string())
    })?;
    let api_public = parse_bool("ARCO_API_PUBLIC", api_public)?;

    posture_from_values(environment, api_public)
}

fn posture_from_values(environment: &str, api_public: bool) -> Result<Posture> {
    let environment = environment.to_ascii_lowercase();
    let posture = match (environment.as_str(), api_public) {
        ("dev", false) => Posture::Dev,
        ("staging" | "prod", false) => Posture::Private,
        ("dev" | "staging" | "prod", true) => Posture::Public,
        _ => {
            return Err(Error::InvalidInput(format!(
                "ARCO_ENVIRONMENT must be one of dev, staging, prod (got {environment})"
            )));
        }
    };

    Ok(posture)
}

/// Any value that is set must be a binding. An empty one is a mistake, not a
/// request for the default catalog.
fn parse_indexed_catalog(value: &std::ffi::OsStr) -> Result<IndexedCatalogConfig> {
    let value = value.to_str().ok_or_else(|| {
        Error::InvalidInput("ARCO_INDEXED_CATALOG must be valid UTF-8".to_string())
    })?;
    serde_json::from_str(value)
        .map_err(|error| Error::InvalidInput(format!("invalid ARCO_INDEXED_CATALOG: {error}")))
}

/// Whether this indexed deployment requires the tenant root.
///
/// # Errors
/// Invalid flags or an unsupported build cannot turn enforcement off.
pub fn indexed_tenant_identity_from_env() -> Result<bool> {
    indexed_flag_from_env("ARCO_INDEXED_TENANT_IDENTITY")
}

fn indexed_flag_from_env(name: &str) -> Result<bool> {
    parse_indexed_flag(name, std::env::var_os(name).as_deref())
}

fn parse_indexed_flag(name: &str, flag: Option<&std::ffi::OsStr>) -> Result<bool> {
    match flag {
        None => Ok(false),
        Some(value) if value == "false" => Ok(false),
        Some(value) if value == "true" && cfg!(feature = "experimental-indexed-catalog") => {
            Ok(true)
        }
        Some(_) => Err(Error::InvalidInput(format!(
            "{name} requires true or false and indexed support"
        ))),
    }
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name).ok().and_then(|v| {
        let trimmed = v.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

/// Reads a secret from `name`, or from the file that `name` + `_FILE` names.
///
/// The file form keeps the secret out of the process environment, for
/// example as a mounted container secret. A symbolic link is followed to the
/// file it names, as Kubernetes secret volumes need. Surrounding whitespace,
/// such as a trailing newline, is trimmed, as for the inline form. Setting both
/// forms is an error, as is an unreadable or empty file. Errors name the
/// variable and the path, never the secret.
fn env_secret(name: &str) -> Result<Option<String>> {
    let file_var = format!("{name}_FILE");
    secret_from_sources(name, env_string(name), &file_var, env_string(&file_var))
}

fn secret_from_sources(
    name: &str,
    inline: Option<String>,
    file_var: &str,
    path: Option<String>,
) -> Result<Option<String>> {
    match (inline, path) {
        (None, None) => Ok(None),
        (Some(value), None) => Ok(Some(value)),
        (Some(_), Some(_)) => Err(Error::InvalidInput(format!(
            "{name} and {file_var} cannot both be set"
        ))),
        (None, Some(path)) => {
            let contents = std::fs::read_to_string(&path).map_err(|e| {
                Error::InvalidInput(format!("{file_var} failed to read {path}: {e}"))
            })?;
            let value = contents.trim();
            if value.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "{file_var} names an empty file: {path}"
                )));
            }
            Ok(Some(value.to_string()))
        }
    }
}

fn env_u16(name: &str) -> Result<Option<u16>> {
    let Some(v) = env_string(name) else {
        return Ok(None);
    };
    v.parse::<u16>()
        .map(Some)
        .map_err(|e| Error::InvalidInput(format!("{name} must be a u16: {e}")))
}

fn env_u64(name: &str) -> Result<Option<u64>> {
    let Some(v) = env_string(name) else {
        return Ok(None);
    };
    v.parse::<u64>()
        .map(Some)
        .map_err(|e| Error::InvalidInput(format!("{name} must be a u64: {e}")))
}

fn env_usize(name: &str) -> Result<Option<usize>> {
    let Some(v) = env_string(name) else {
        return Ok(None);
    };
    v.parse::<usize>()
        .map(Some)
        .map_err(|e| Error::InvalidInput(format!("{name} must be a usize: {e}")))
}

fn parse_bool(name: &str, value: &str) -> Result<bool> {
    let value = value.trim().to_ascii_lowercase();
    match value.as_str() {
        "true" | "1" | "yes" | "y" => Ok(true),
        "false" | "0" | "no" | "n" => Ok(false),
        _ => Err(Error::InvalidInput(format!(
            "{name} must be a boolean (true/false/1/0)"
        ))),
    }
}

fn parse_compactor_auth_mode(name: &str, value: &str) -> Result<CompactorAuthMode> {
    let mode = value.trim().to_ascii_lowercase();
    match mode.as_str() {
        "none" => Ok(CompactorAuthMode::None),
        "static_bearer" => Ok(CompactorAuthMode::StaticBearer),
        "gcp_id_token" => Ok(CompactorAuthMode::GcpIdToken),
        _ => Err(Error::InvalidInput(format!(
            "{name} must be one of: none, static_bearer, gcp_id_token (got {value})"
        ))),
    }
}

fn env_bool(name: &str) -> Result<Option<bool>> {
    let Some(v) = env_string(name) else {
        return Ok(None);
    };
    parse_bool(name, &v).map(Some)
}

fn env_datetime(name: &str) -> Result<Option<DateTime<Utc>>> {
    let Some(v) = env_string(name) else {
        return Ok(None);
    };
    let parsed = DateTime::parse_from_rfc3339(&v).map_err(|e| {
        Error::InvalidInput(format!(
            "{name} must be RFC3339 (e.g. 2025-01-01T00:00:00Z): {e}"
        ))
    })?;
    Ok(Some(parsed.with_timezone(&Utc)))
}

fn parse_cors_allowed_origins(value: &str) -> Vec<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed == "*" {
        return vec!["*".to_string()];
    }

    trimmed
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// JWT configuration for production authentication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtConfig {
    /// HS256 secret used to verify bearer tokens.
    ///
    /// In production this should be delivered via secret manager / env var,
    /// not checked into config files.
    #[serde(default, skip_serializing)]
    pub hs256_secret: Option<Redacted<String>>,
    /// RS256 public key in PEM format for verifying bearer tokens.
    ///
    /// Prefer `ARCO_JWT_PUBLIC_KEY_PATH` to avoid multiline env vars.
    #[serde(default, skip_serializing)]
    pub rs256_public_key_pem: Option<Redacted<String>>,

    /// Optional issuer (`iss`) to enforce.
    #[serde(default)]
    pub issuer: Option<String>,

    /// Optional audience (`aud`) to enforce.
    #[serde(default)]
    pub audience: Option<String>,

    /// Claim name that contains the tenant identifier.
    #[serde(default = "default_tenant_claim")]
    pub tenant_claim: String,

    /// Claim name that contains the workspace identifier.
    #[serde(default = "default_workspace_claim")]
    pub workspace_claim: String,

    /// Claim name that contains the user identifier.
    #[serde(default = "default_user_claim")]
    pub user_claim: String,

    /// Claim name that contains group memberships.
    ///
    /// When absent, the request principal has no groups.
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
}

impl Default for JwtConfig {
    fn default() -> Self {
        Self {
            hs256_secret: None,
            rs256_public_key_pem: None,
            issuer: None,
            audience: None,
            tenant_claim: default_tenant_claim(),
            workspace_claim: default_workspace_claim(),
            user_claim: default_user_claim(),
            groups_claim: default_groups_claim(),
        }
    }
}

fn default_tenant_claim() -> String {
    "tenant".to_string()
}

fn default_workspace_claim() -> String {
    "workspace".to_string()
}

fn default_user_claim() -> String {
    "sub".to_string()
}

fn default_groups_claim() -> String {
    "groups".to_string()
}

fn normalize_pem(pem: &str) -> String {
    let trimmed = pem.trim();
    if trimmed.contains("\\n") && !trimmed.contains('\n') {
        trimmed.replace("\\n", "\n")
    } else {
        trimmed.to_string()
    }
}

#[cfg(test)]
mod tests {
    use arco_catalog::CatalogAuthorityKind;

    use super::*;

    #[test]
    fn indexed_catalog_queue_is_strict_and_disabled_by_default() {
        use std::ffi::OsStr;
        let parse = |value| parse_indexed_flag("ARCO_INDEXED_CATALOG_QUEUE", value);
        assert!(!Config::default().indexed_catalog_queue);
        assert!(!parse(None).unwrap());
        assert!(!parse(Some(OsStr::new("false"))).unwrap());
        for value in ["", "1", "yes", "TRUE", " true", "false "] {
            assert!(parse(Some(OsStr::new(value))).is_err());
        }
        let enabled = parse(Some(OsStr::new("true")));
        if cfg!(feature = "experimental-indexed-catalog") {
            assert!(enabled.unwrap());
        } else {
            assert!(enabled.is_err());
        }
    }

    fn secret_file(contents: &str) -> tempfile::NamedTempFile {
        use std::io::Write as _;
        let mut file = tempfile::NamedTempFile::new().expect("create secret file");
        file.write_all(contents.as_bytes())
            .expect("write secret file");
        file
    }

    fn file_path(file: &tempfile::NamedTempFile) -> String {
        file.path().to_string_lossy().into_owned()
    }

    #[test]
    fn secret_sources_read_inline_value() {
        let value = secret_from_sources(
            "ARCO_JWT_SECRET",
            Some("inline-secret".to_string()),
            "ARCO_JWT_SECRET_FILE",
            None,
        )
        .expect("inline secret");
        assert_eq!(value.as_deref(), Some("inline-secret"));
    }

    #[test]
    fn secret_sources_read_file_and_trim_trailing_newline() {
        let file = secret_file("file-secret-at-least-32-bytes-long\n");
        let value = secret_from_sources(
            "ARCO_TASK_TOKEN_SECRET",
            None,
            "ARCO_TASK_TOKEN_SECRET_FILE",
            Some(file_path(&file)),
        )
        .expect("file secret");
        assert_eq!(value.as_deref(), Some("file-secret-at-least-32-bytes-long"));
    }

    #[test]
    fn secret_sources_unset_is_none() {
        let value = secret_from_sources("ARCO_JWT_SECRET", None, "ARCO_JWT_SECRET_FILE", None)
            .expect("unset secret");
        assert_eq!(value, None);
    }

    #[test]
    fn secret_sources_reject_both_forms_without_leaking() {
        let file = secret_file("file-secret-sentinel");
        let error = secret_from_sources(
            "ARCO_JWT_SECRET",
            Some("inline-secret-sentinel".to_string()),
            "ARCO_JWT_SECRET_FILE",
            Some(file_path(&file)),
        )
        .expect_err("both forms");
        let message = error.to_string();
        assert!(
            message.contains("ARCO_JWT_SECRET and ARCO_JWT_SECRET_FILE"),
            "{message}"
        );
        assert!(!message.contains("sentinel"), "{message}");
    }

    #[test]
    fn secret_sources_reject_empty_file() {
        let file = secret_file(" \n");
        let error = secret_from_sources(
            "ARCO_JWT_SECRET",
            None,
            "ARCO_JWT_SECRET_FILE",
            Some(file_path(&file)),
        )
        .expect_err("empty file");
        assert!(
            error
                .to_string()
                .contains("ARCO_JWT_SECRET_FILE names an empty file")
        );
    }

    #[test]
    fn secret_sources_reject_missing_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let missing = dir.path().join("missing-secret");
        let error = secret_from_sources(
            "ARCO_JWT_SECRET",
            None,
            "ARCO_JWT_SECRET_FILE",
            Some(missing.to_string_lossy().into_owned()),
        )
        .expect_err("missing file");
        assert!(
            error
                .to_string()
                .contains("ARCO_JWT_SECRET_FILE failed to read")
        );
    }

    #[cfg(unix)]
    #[test]
    fn secret_sources_unreadable_file_names_variable_and_path_not_contents() {
        use std::os::unix::fs::PermissionsExt as _;

        let file = secret_file("unreadable-secret-sentinel");
        std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(0o000))
            .expect("make the secret file unreadable");
        if std::fs::read(file.path()).is_ok() {
            // Root (or CAP_DAC_OVERRIDE) reads it regardless of the mode, so
            // the permission error cannot happen here.
            eprintln!("skipped: this user can read a mode 000 file");
            return;
        }

        let path = file_path(&file);
        let error = secret_from_sources(
            "ARCO_TASK_TOKEN_SECRET",
            None,
            "ARCO_TASK_TOKEN_SECRET_FILE",
            Some(path.clone()),
        )
        .expect_err("unreadable file");
        let message = error.to_string();
        assert!(
            message.contains("ARCO_TASK_TOKEN_SECRET_FILE failed to read"),
            "{message}"
        );
        assert!(message.contains(&path), "{message}");
        assert!(
            message.to_ascii_lowercase().contains("permission denied"),
            "{message}"
        );
        assert!(!message.contains("sentinel"), "{message}");
    }

    #[cfg(unix)]
    #[test]
    fn secret_sources_follow_a_symlink_to_a_readable_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let target = dir.path().join("secret-target");
        std::fs::write(&target, "symlinked-secret-at-least-32-bytes\n").expect("write target");
        let link = dir.path().join("secret-link");
        std::os::unix::fs::symlink(&target, &link).expect("create symlink");

        let value = secret_from_sources(
            "ARCO_JWT_SECRET",
            None,
            "ARCO_JWT_SECRET_FILE",
            Some(link.to_string_lossy().into_owned()),
        )
        .expect("a symlink to a readable file is followed");
        assert_eq!(value.as_deref(), Some("symlinked-secret-at-least-32-bytes"));

        // A dangling link fails like a missing file, without the old contents.
        std::fs::remove_file(&target).expect("remove target");
        let error = secret_from_sources(
            "ARCO_JWT_SECRET",
            None,
            "ARCO_JWT_SECRET_FILE",
            Some(link.to_string_lossy().into_owned()),
        )
        .expect_err("dangling symlink");
        let message = error.to_string();
        assert!(
            message.contains("ARCO_JWT_SECRET_FILE failed to read"),
            "{message}"
        );
        assert!(!message.contains("symlinked-secret"), "{message}");
    }

    #[test]
    fn task_output_cap_defaults_to_4_mib_and_is_bounded() {
        let config = Config::default();
        assert_eq!(config.task_output_max_bytes(), 4 * 1024 * 1024);
        assert_eq!(validate_task_output_max_bytes(1).unwrap(), 1);
        assert_eq!(
            validate_task_output_max_bytes(256 * 1024 * 1024).unwrap(),
            256 * 1024 * 1024
        );
        assert!(validate_task_output_max_bytes(0).is_err());
        assert!(validate_task_output_max_bytes(256 * 1024 * 1024 + 1).is_err());

        let oversized: Config = serde_json::from_value(serde_json::json!({
            "http_port": 8080,
            "grpc_port": 9090,
            "debug": false,
            "task_output_max_bytes": u64::MAX,
        }))
        .unwrap();
        assert_eq!(oversized.task_output_max_bytes(), 256 * 1024 * 1024);
    }

    #[test]
    fn task_input_cap_defaults_to_4_mib_and_is_bounded() {
        assert_eq!(Config::default().task_input_max_bytes(), 4 * 1024 * 1024);
        assert_eq!(validate_task_input_max_bytes(1).unwrap(), 1);
        assert_eq!(
            validate_task_input_max_bytes(256 * 1024 * 1024).unwrap(),
            256 * 1024 * 1024
        );
        assert!(validate_task_input_max_bytes(0).is_err());
        assert!(validate_task_input_max_bytes(256 * 1024 * 1024 + 1).is_err());
        let oversized: Config = serde_json::from_value(serde_json::json!({
            "http_port": 8080,
            "grpc_port": 9090,
            "debug": false,
            "task_input_max_bytes": u64::MAX,
        }))
        .unwrap();
        assert_eq!(oversized.task_input_max_bytes(), 256 * 1024 * 1024);
        let zero = Config {
            task_input_max_bytes: 0,
            ..Config::default()
        };
        assert_eq!(zero.task_input_max_bytes(), 1);
    }

    #[test]
    fn task_output_upload_concurrency_defaults_to_8_and_is_bounded() {
        assert_eq!(Config::default().task_output_max_concurrent_uploads(), 8);
        assert_eq!(validate_task_output_max_concurrent_uploads(1).unwrap(), 1);
        assert_eq!(
            validate_task_output_max_concurrent_uploads(1024).unwrap(),
            1024
        );
        assert!(validate_task_output_max_concurrent_uploads(0).is_err());
        assert!(validate_task_output_max_concurrent_uploads(1025).is_err());
        let zero = Config {
            task_output_max_concurrent_uploads: 0,
            ..Config::default()
        };
        assert_eq!(zero.task_output_max_concurrent_uploads(), 1);
    }

    #[test]
    fn task_log_upload_concurrency_limits() {
        assert_eq!(Config::default().task_log_max_concurrent_uploads(), 2);
        assert_eq!(validate_task_log_max_concurrent_uploads(1).unwrap(), 1);
        assert_eq!(validate_task_log_max_concurrent_uploads(32).unwrap(), 32);
        assert!(validate_task_log_max_concurrent_uploads(0).is_err());
        assert!(validate_task_log_max_concurrent_uploads(33).is_err());
        let config = Config {
            task_log_max_concurrent_uploads: 33,
            ..Config::default()
        };
        assert_eq!(config.task_log_max_concurrent_uploads(), 32);
    }

    #[test]
    fn api_secret_config_diagnostics_redact_secrets() {
        use crate::server::AppState;
        use arco_core::storage::MemoryBackend;
        use serde_json::{from_value, json, to_string};

        let jwt = "api-jwt-config-sentinel";
        let metrics = "api-metrics-config-sentinel";
        let task = "api-task-config-sentinel-at-least-32-bytes";
        let bearer = "api-compactor-bearer-sentinel";
        let audit = STANDARD.encode("api-audit-key-sentinel");
        let cursor = STANDARD.encode("api-cursor-key-sentinel-32-bytes");
        let pem = "misconfigured-api-key-pem-sentinel";
        let compactor_url = "https://user:compactor-url-password-sentinel@compactor.example";
        let orchestration_url = "https://bearer:orchestration-url-token-sentinel@compactor.example";
        let metadata_url = "https://user:metadata-url-password-sentinel@metadata.example";
        let mut input = serde_json::to_value(Config::default()).expect("config defaults");
        input["debug"] = json!(true);
        input["jwt"]["hs256_secret"] = json!(jwt);
        input["jwt"]["rs256_public_key_pem"] = json!(pem);
        input["compactor_url"] = json!(compactor_url);
        input["orchestration_compactor_url"] = json!(orchestration_url);
        input["metrics_secret"] = json!(metrics);
        input["task_token"]["hs256Secret"] = json!(task);
        input["compactor_auth"] = json!({
            "mode": "static_bearer",
            "static_bearer_token": bearer,
            "metadata_url": metadata_url
        });
        input["audit"]["actor_hmac_key"] = json!(audit);
        input["catalog_control_v1_root"] = json!({
            "tenant_id": "pilot-tenant",
            "workspace_id": "pilot-workspace"
        });
        input["catalog_control_v1_cursor_key"] = json!(cursor);
        let config: Config = from_value(input).expect("config input");
        config
            .task_token
            .validate()
            .expect("valid task token config");
        config
            .compactor_auth
            .validate(config.debug)
            .expect("valid compactor auth");
        assert_eq!(config.jwt.hs256_secret.as_ref().unwrap().expose_str(), jwt);
        assert_eq!(
            config
                .catalog_control_v1_cursor_key
                .as_ref()
                .unwrap()
                .decode()
                .unwrap(),
            *b"api-cursor-key-sentinel-32-bytes"
        );
        let error = config
            .compactor_auth
            .validate(false)
            .expect_err("metadata URL requires debug mode");
        assert!(!format!("{error:?} {error}").contains("metadata-url-password-sentinel"));
        let dump = to_string(&config).expect("diagnostic JSON");
        let debug = format!("{config:?}");
        let state = AppState::new(config, Arc::new(MemoryBackend::new()));
        let state_debug = format!("{state:?}");
        for sentinel in [
            jwt,
            metrics,
            task,
            bearer,
            &audit,
            &cursor,
            pem,
            "compactor-url-password-sentinel",
            "orchestration-url-token-sentinel",
            "metadata-url-password-sentinel",
        ] {
            assert!(!debug.contains(sentinel), "Config Debug leaked {sentinel}");
            assert!(
                !state_debug.contains(sentinel),
                "AppState Debug leaked {sentinel}"
            );
            assert!(
                !dump.contains(sentinel),
                "configuration JSON leaked {sentinel}"
            );
        }
    }

    #[test]
    fn api_secret_config_validation_redacts_malformed_key() {
        let sentinel = "invalid-cursor-config-sentinel";
        let config = Config {
            catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
                tenant_id: "pilot-tenant".into(),
                workspace_id: "pilot-workspace".into(),
            }),
            catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(sentinel)),
            ..Config::default()
        };
        let error = config
            .catalog_authority_bindings()
            .expect_err("malformed key");
        assert!(!format!("{error:?} {error}").contains(sentinel));
    }

    #[test]
    fn posture_rejects_invalid_environment() {
        let err = posture_from_values("qa", false).unwrap_err();
        assert!(matches!(err, Error::InvalidInput(_)));
    }

    #[test]
    fn posture_maps_environment_and_public_flag() -> Result<()> {
        assert_eq!(posture_from_values("dev", false)?, Posture::Dev);
        assert_eq!(posture_from_values("DEV", false)?, Posture::Dev);
        assert_eq!(posture_from_values("dev", true)?, Posture::Public);
        assert_eq!(posture_from_values("staging", false)?, Posture::Private);
        assert_eq!(posture_from_values("staging", true)?, Posture::Public);
        assert_eq!(posture_from_values("prod", false)?, Posture::Private);
        assert_eq!(posture_from_values("prod", true)?, Posture::Public);
        Ok(())
    }

    #[test]
    fn posture_env_values_require_environment() {
        let err = posture_from_env_values(None, Some("false")).unwrap_err();
        assert!(matches!(err, Error::InvalidInput(_)));
    }

    #[test]
    fn posture_env_values_require_api_public() {
        let err = posture_from_env_values(Some("dev"), None).unwrap_err();
        assert!(matches!(err, Error::InvalidInput(_)));
    }

    #[test]
    fn posture_env_values_reject_invalid_api_public() {
        let err = posture_from_env_values(Some("dev"), Some("maybe")).unwrap_err();
        assert!(matches!(err, Error::InvalidInput(_)));
    }

    #[test]
    fn iceberg_credential_vending_default_is_false() {
        let config = IcebergApiConfig::default();
        assert!(!config.enable_credential_vending);
    }

    #[test]
    fn iceberg_multi_table_transactions_default_is_false() {
        let config = IcebergApiConfig::default();
        assert!(!config.allow_multi_table_transactions);
    }

    #[test]
    fn catalog_authority_binding_defaults_to_legacy_and_matches_only_exact_control_root()
    -> Result<()> {
        let default_bindings = Config::default().catalog_authority_bindings()?;
        assert_eq!(
            default_bindings.resolve("tenant-a", "workspace-a"),
            CatalogAuthorityKind::Legacy
        );

        let config = Config {
            catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
                tenant_id: "pilot-tenant".to_string(),
                workspace_id: "pilot-workspace".to_string(),
            }),
            catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            )),
            ..Config::default()
        };
        let bindings = config.catalog_authority_bindings()?;
        assert_eq!(
            bindings.resolve("pilot-tenant", "pilot-workspace"),
            CatalogAuthorityKind::ControlV1
        );
        assert_eq!(
            bindings.resolve("pilot-tenant", "other-workspace"),
            CatalogAuthorityKind::Legacy
        );
        assert_eq!(
            bindings.resolve("other-tenant", "pilot-workspace"),
            CatalogAuthorityKind::Legacy
        );
        Ok(())
    }

    #[test]
    fn catalog_authority_binding_rejects_invalid_exact_root() {
        let config = Config {
            catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
                tenant_id: String::new(),
                workspace_id: "pilot-workspace".to_string(),
            }),
            catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            )),
            ..Config::default()
        };
        assert!(matches!(
            config.catalog_authority_bindings(),
            Err(Error::InvalidInput(_))
        ));
    }

    fn control_config_with_budget(budget_ms: Option<u64>, with_root: bool) -> Config {
        Config {
            catalog_control_v1_root: with_root.then(|| ControlV1CatalogRootConfig {
                tenant_id: "pilot-tenant".to_string(),
                workspace_id: "pilot-workspace".to_string(),
            }),
            catalog_control_v1_cursor_key: with_root.then(|| {
                ControlV1CursorKeyConfig::new("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
            }),
            catalog_control_v1_conflict_budget_ms: budget_ms,
            ..Config::default()
        }
    }

    #[test]
    fn the_control_conflict_budget_defaults_to_one_and_a_half_seconds() -> Result<()> {
        let bindings = control_config_with_budget(None, true).catalog_authority_bindings()?;
        assert_eq!(
            bindings.conflict_budget(),
            std::time::Duration::from_millis(1_500)
        );
        Ok(())
    }

    #[test]
    fn the_control_conflict_budget_is_configurable_in_milliseconds() -> Result<()> {
        let bindings =
            control_config_with_budget(Some(3_000), true).catalog_authority_bindings()?;
        assert_eq!(
            bindings.conflict_budget(),
            std::time::Duration::from_secs(3)
        );
        Ok(())
    }

    #[test]
    fn an_invalid_or_unused_control_conflict_budget_is_refused_not_ignored() {
        for config in [
            control_config_with_budget(Some(0), true),
            control_config_with_budget(Some(30_001), true),
            control_config_with_budget(Some(3_000), false),
        ] {
            assert!(
                matches!(
                    config.catalog_authority_bindings(),
                    Err(Error::InvalidInput(_))
                ),
                "{:?}",
                config.catalog_control_v1_conflict_budget_ms
            );
        }
    }

    #[test]
    fn control_binding_requires_a_valid_redacted_replica_stable_cursor_key() {
        let missing = Config {
            catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
                tenant_id: "pilot-tenant".to_string(),
                workspace_id: "pilot-workspace".to_string(),
            }),
            ..Config::default()
        };
        assert!(matches!(
            missing.catalog_authority_bindings(),
            Err(Error::InvalidInput(message)) if message.contains("CURSOR_KEY is required")
        ));

        let invalid = Config {
            catalog_control_v1_root: missing.catalog_control_v1_root,
            catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new("not-base64")),
            ..Config::default()
        };
        assert!(matches!(
            invalid.catalog_authority_bindings(),
            Err(Error::InvalidInput(message)) if message.contains("must be base64")
        ));

        let dangling = Config {
            catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            )),
            ..Config::default()
        };
        assert!(matches!(
            dangling.catalog_authority_bindings(),
            Err(Error::InvalidInput(message)) if message.contains("requires a control/v1")
        ));
        assert!(!format!("{dangling:?}").contains("AAAAAAAAAAAAAAAA"));
    }

    #[test]
    fn parse_bool_accepts_true_values() {
        assert!(parse_bool("TEST", "true").unwrap());
        assert!(parse_bool("TEST", "1").unwrap());
        assert!(parse_bool("TEST", "yes").unwrap());
        assert!(parse_bool("TEST", "TRUE").unwrap());
    }

    #[test]
    fn parse_bool_accepts_false_values() {
        assert!(!parse_bool("TEST", "false").unwrap());
        assert!(!parse_bool("TEST", "0").unwrap());
        assert!(!parse_bool("TEST", "no").unwrap());
        assert!(!parse_bool("TEST", "FALSE").unwrap());
    }

    #[test]
    fn parse_bool_rejects_invalid_values() {
        assert!(parse_bool("TEST", "maybe").is_err());
        assert!(parse_bool("TEST", "").is_err());
    }

    #[test]
    fn parse_compactor_auth_mode_accepts_all_modes() -> Result<()> {
        assert_eq!(
            parse_compactor_auth_mode("TEST", "none")?,
            CompactorAuthMode::None
        );
        assert_eq!(
            parse_compactor_auth_mode("TEST", "static_bearer")?,
            CompactorAuthMode::StaticBearer
        );
        assert_eq!(
            parse_compactor_auth_mode("TEST", "gcp_id_token")?,
            CompactorAuthMode::GcpIdToken
        );
        Ok(())
    }

    #[test]
    fn parse_compactor_auth_mode_rejects_invalid_value() {
        let err = parse_compactor_auth_mode("TEST", "legacy").unwrap_err();
        let Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("TEST"));
        assert!(message.contains("legacy"));
    }

    #[test]
    fn compactor_auth_debug_redacts_static_token() {
        let auth = CompactorAuthConfig::static_bearer("super-secret");
        let dbg = format!("{auth:?}");
        assert!(dbg.contains("REDACTED"));
        assert!(!dbg.contains("super-secret"));
    }

    #[test]
    fn compactor_auth_metadata_override_rejected_outside_debug() {
        let auth = CompactorAuthConfig::gcp_id_token(None)
            .with_metadata_url("http://127.0.0.1:8181/token");
        let err = auth
            .validate(false)
            .expect_err("metadata override should be blocked outside debug");
        let Error::InvalidInput(message) = err else {
            panic!("unexpected error: {err:?}");
        };
        assert!(message.contains("ARCO_COMPACTOR_GCP_METADATA_URL"));
    }

    #[test]
    fn compactor_auth_metadata_override_allowed_in_debug() -> Result<()> {
        let auth = CompactorAuthConfig::gcp_id_token(None)
            .with_metadata_url("http://127.0.0.1:8181/token");
        auth.validate(true)?;
        Ok(())
    }
}
