//! Durable idempotency markers for exactly-once catalog DDL semantics.
//!
//! This module provides idempotency support for catalog DDL operations:
//! - `create_namespace`: Creates a namespace with idempotent retry semantics
//! - `register_table`: Registers a table with idempotent retry semantics
//! - `create_catalog`: Creates a catalog with idempotent retry semantics
//! - `create_schema`: Creates a schema within a catalog with idempotent retry semantics
//! - `register_table_in_schema`: Registers a table within a schema with idempotent retry semantics
//!
//! ## Protocol
//!
//! 1. Client sends request with `Idempotency-Key` header (must be `UUIDv7`)
//! 2. Server computes SHA256 hash of canonical request body (RFC 8785 JCS)
//! 3. Server attempts to claim marker (`DoesNotExist` precondition):
//!    - Success: Proceed with operation, finalize marker on completion
//!    - Exists with same `request_hash`: Return cached response (idempotent replay)
//!    - Exists with different `request_hash`: Return 409 Conflict
//!
//! ## Storage Layout
//!
//! ```text
//! _catalog/idempotency/{operation}/{key_hash_prefix}/{key_hash}.json
//! ```
//!
//! Where:
//! - `operation`: One of `create_namespace`, `register_table`, `create_catalog`, `create_schema`, `register_table_in_schema`
//! - `key_hash_prefix`: First 2 characters of `SHA256(idempotency_key)`
//! - `key_hash`: Full `SHA256(idempotency_key)`

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};

use crate::authz::formats::{NewFormatPermit, PermittedBinding};
use crate::error::{CatalogError, Result};
use crate::metrics::{record_idempotency_check, record_idempotency_takeover};

/// Prefix for catalog idempotency markers.
pub const CATALOG_IDEMPOTENCY_PREFIX: &str = "_catalog/idempotency";

/// Default timeout for stale in-progress markers (5 minutes).
pub const DEFAULT_STALE_TIMEOUT: chrono::Duration = chrono::Duration::minutes(5);

/// Calculates Retry-After value with jitter to prevent thundering herd.
///
/// Returns remaining time until marker becomes stale, with +0% to +20% jitter,
/// clamped to `[1, 300]` seconds. Jitter is non-negative so clients retry
/// at or after the stale deadline, avoiding wasted 409 responses.
#[must_use]
pub fn calculate_retry_after(started_at: DateTime<Utc>, stale_timeout: chrono::Duration) -> u64 {
    calculate_retry_after_at(Utc::now(), started_at, stale_timeout)
}

#[must_use]
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn calculate_retry_after_at(
    now: DateTime<Utc>,
    started_at: DateTime<Utc>,
    stale_timeout: chrono::Duration,
) -> u64 {
    let elapsed = now.signed_duration_since(started_at);
    let remaining_secs = (stale_timeout - elapsed).num_seconds().max(0) as f64;

    let nanos = f64::from(now.timestamp_subsec_nanos());
    let jitter_factor = nanos.mul_add(0.2 / 1_000_000_000.0, 1.0);
    let with_jitter = (remaining_secs * jitter_factor) as u64;

    with_jitter.clamp(1, 300)
}

/// Type of catalog DDL operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogOperation {
    /// Create a namespace.
    CreateNamespace,
    /// Register a table in the catalog.
    RegisterTable,
    /// Create a catalog.
    CreateCatalog,
    /// Create a schema within a catalog.
    CreateSchema,
    /// Register a table within a schema.
    RegisterTableInSchema,
}

impl CatalogOperation {
    /// Returns the operation as a path segment.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CreateNamespace => "create_namespace",
            Self::RegisterTable => "register_table",
            Self::CreateCatalog => "create_catalog",
            Self::CreateSchema => "create_schema",
            Self::RegisterTableInSchema => "register_table_in_schema",
        }
    }
}

/// Status of an idempotency marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdempotencyStatus {
    /// Operation is in progress - marker claimed, not yet finalized.
    InProgress,
    /// Operation succeeded - response cached for replay.
    Committed,
    /// Operation failed with a terminal error - error cached for replay.
    Failed,
}

/// Durable idempotency marker for catalog DDL deduplication.
///
/// Path: `_catalog/idempotency/{operation}/{key_hash_prefix}/{key_hash}.json`
///
/// The marker goes through these states:
/// 1. `InProgress` - Claimed before starting DDL work
/// 2. `Committed` - Finalized after successful DDL completion
/// 3. `Failed` - Finalized after terminal 4xx error
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogIdempotencyMarker {
    /// Current status of this marker.
    pub status: IdempotencyStatus,

    /// The raw idempotency key from the request header.
    pub idempotency_key: String,

    /// SHA256 hash of the idempotency key (used in path).
    pub idempotency_key_hash: String,

    /// Type of catalog operation.
    pub operation: CatalogOperation,

    /// SHA256 hash of the canonical request body (RFC 8785 JCS).
    pub request_hash: String,

    /// When this marker was created/claimed.
    pub started_at: DateTime<Utc>,

    /// When the operation was finalized (success or failure).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<DateTime<Utc>>,

    /// When the operation failed (only set for Failed status).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_at: Option<DateTime<Utc>>,

    /// HTTP status code of the failure (only set for Failed status).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_http_status: Option<u16>,

    /// Error message (only set for Failed status).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,

    /// Entity ID created or reserved by this operation (`namespace_id` or `table_id`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<String>,

    /// Entity name created or reserved by this operation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entity_name: Option<String>,

    /// Caller binding (ADR-045 section 7.1).
    ///
    /// Written only after the scope's format-capability marker. A marker
    /// without a binding was written before the marker and replays as before.
    /// A bound marker answers a retry only for the same scope, principal,
    /// operation and request hash; every other retry is
    /// [`IdempotencyCheck::Conflict`], which discloses nothing about the
    /// original request.
    ///
    /// Private: a binding is set only through [`Self::bind`], from a
    /// [`PermittedBinding`], and a store writes a bound marker only with a
    /// new-format permit for the binding's scope (ADR-045 section 14.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<Box<arco_core::ReplayBinding>>,

    /// The new-format permit this process holds for writing `binding`; never
    /// persisted. A marker decoded from storage has none: its binding is
    /// only kept by an in-place rewrite.
    #[serde(skip)]
    binding_permit: Option<Box<NewFormatPermit>>,
}

impl CatalogIdempotencyMarker {
    /// Computes the SHA256 hash of an idempotency key.
    #[must_use]
    pub fn hash_key(key: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(key.as_bytes());
        hex::encode(hasher.finalize())
    }

    /// Returns the storage path for a marker.
    ///
    /// Path: `_catalog/idempotency/{operation}/{key_hash_prefix}/{key_hash}.json`
    #[must_use]
    pub fn storage_path(operation: CatalogOperation, idempotency_key_hash: &str) -> String {
        let prefix = &idempotency_key_hash[..2.min(idempotency_key_hash.len())];
        format!(
            "{}/{}/{}/{}.json",
            CATALOG_IDEMPOTENCY_PREFIX,
            operation.as_str(),
            prefix,
            idempotency_key_hash
        )
    }

    /// Creates a new in-progress marker.
    #[must_use]
    pub fn new_in_progress(
        idempotency_key: String,
        operation: CatalogOperation,
        request_hash: String,
    ) -> Self {
        let idempotency_key_hash = Self::hash_key(&idempotency_key);
        Self {
            status: IdempotencyStatus::InProgress,
            idempotency_key,
            idempotency_key_hash,
            operation,
            request_hash,
            started_at: Utc::now(),
            committed_at: None,
            failed_at: None,
            error_http_status: None,
            error_message: None,
            entity_id: None,
            entity_name: None,
            binding: None,
            binding_permit: None,
        }
    }

    /// The caller binding, if the marker is bound.
    #[must_use]
    pub fn binding(&self) -> Option<&arco_core::ReplayBinding> {
        self.binding.as_deref()
    }

    /// Binds the marker to a caller. Only a [`PermittedBinding`] can do
    /// this: the binding is new-format state (ADR-045 section 14.3).
    #[must_use]
    pub fn bind(mut self, binding: PermittedBinding) -> Self {
        let (binding, permit) = binding.into_parts();
        self.binding_permit = Some(Box::new(permit));
        self.binding = Some(Box::new(binding));
        self
    }

    /// Whether this marker answers a request with `request_hash` and the
    /// caller binding `request` (ADR-045 section 7.1): the same request hash
    /// and, for a bound marker, the same scope, principal, operation and
    /// digest. A request without a principal never matches a bound marker.
    #[must_use]
    pub fn admits(&self, request_hash: &str, request: Option<&arco_core::ReplayBinding>) -> bool {
        self.request_hash == request_hash
            && self
                .binding
                .as_ref()
                .is_none_or(|binding| binding.admits(request).is_ok())
    }

    /// Whether this marker carries a binding introduced in this process
    /// with a permit for `scope`, which must also be the binding's scope.
    fn binding_introduced_for(&self, scope: &arco_core::AuthorityScope) -> bool {
        match (self.binding.as_deref(), &self.binding_permit) {
            (Some(binding), Some(permit)) => permit.covers(scope) && binding.scope.is(scope),
            _ => false,
        }
    }

    /// Finalizes the marker as committed.
    #[must_use]
    pub fn finalize_committed(mut self, entity_id: String, entity_name: String) -> Self {
        self.status = IdempotencyStatus::Committed;
        self.committed_at = Some(Utc::now());
        self.failed_at = None;
        self.error_http_status = None;
        self.error_message = None;
        self.entity_id = Some(entity_id);
        self.entity_name = Some(entity_name);
        self
    }

    /// Records the entity identity reserved for this in-progress request.
    #[must_use]
    pub fn reserve_entity(mut self, entity_id: String, entity_name: String) -> Self {
        self.entity_id = Some(entity_id);
        self.entity_name = Some(entity_name);
        self
    }

    fn reserve_entity_options(
        mut self,
        entity_id: Option<String>,
        entity_name: Option<String>,
    ) -> Self {
        self.entity_id = entity_id;
        self.entity_name = entity_name;
        self
    }

    /// Returns whether this in-progress marker has durable entity ownership proof.
    #[must_use]
    pub fn has_reserved_entity(&self) -> bool {
        self.status == IdempotencyStatus::InProgress
            && self.entity_id.is_some()
            && self.entity_name.is_some()
    }

    /// Finalizes the marker as failed.
    #[must_use]
    pub fn finalize_failed(mut self, http_status: u16, message: String) -> Self {
        debug_assert!(
            (400..500).contains(&http_status),
            "finalize_failed should only be used for terminal 4xx responses"
        );
        self.status = IdempotencyStatus::Failed;
        self.failed_at = Some(Utc::now());
        self.error_http_status = Some(http_status);
        self.error_message = Some(message);
        self.committed_at = None;
        self.entity_id = None;
        self.entity_name = None;
        self
    }

    /// What this marker means for a request with `request_hash` and the caller
    /// binding `request`. Every check of a stored marker decides with this.
    #[must_use]
    pub(crate) fn standing(
        &self,
        request_hash: &str,
        request: Option<&arco_core::ReplayBinding>,
        stale_timeout: chrono::Duration,
    ) -> MarkerStanding {
        if !self.admits(request_hash, request) {
            return MarkerStanding::OtherRequest;
        }
        match self.status {
            IdempotencyStatus::InProgress if self.is_stale(stale_timeout) => {
                MarkerStanding::Abandoned
            }
            IdempotencyStatus::InProgress => MarkerStanding::InProgress,
            IdempotencyStatus::Committed | IdempotencyStatus::Failed => MarkerStanding::Settled,
        }
    }

    /// Returns whether this marker can be taken over (stale in-progress).
    #[must_use]
    pub fn is_stale(&self, timeout: chrono::Duration) -> bool {
        self.status == IdempotencyStatus::InProgress && self.started_at + timeout < Utc::now()
    }

    /// Whether this marker claims the same request as `stored`: the same
    /// key, operation and request hash.
    fn claims(&self, stored: &Self) -> bool {
        self.idempotency_key == stored.idempotency_key
            && self.idempotency_key_hash == stored.idempotency_key_hash
            && self.operation == stored.operation
            && self.request_hash == stored.request_hash
    }

    /// The marker a finalize makes of this one for the outcome `next`
    /// names (ADR-045 section 14.3), or `None` when `next` names no
    /// transition. Every transition leaves `InProgress` and sets only its
    /// own fields:
    ///
    /// - committing sets the status, the commit time and the entity, which
    ///   must be the reserved one when one is reserved;
    /// - failing sets the status, the failure time and the error, and drops
    ///   the reservation;
    /// - reserving sets the entity, and only while none is reserved.
    ///
    /// Everything else (key, operation, request hash, start time and
    /// binding) is this marker's.
    fn transition_to(&self, next: &Self) -> Option<Self> {
        if self.status != IdempotencyStatus::InProgress {
            return None;
        }
        let reserved = match (&self.entity_id, &self.entity_name) {
            (None, None) => None,
            (Some(id), Some(name)) => Some((id, name)),
            _ => return None,
        };
        let mut settled = self.clone();
        settled.binding_permit = None;
        match next.status {
            IdempotencyStatus::Committed => {
                let (Some(at), Some(id), Some(name)) =
                    (next.committed_at, &next.entity_id, &next.entity_name)
                else {
                    return None;
                };
                if reserved.is_some_and(|reserved| reserved != (id, name)) {
                    return None;
                }
                settled.status = IdempotencyStatus::Committed;
                settled.committed_at = Some(at);
                settled.failed_at = None;
                settled.error_http_status = None;
                settled.error_message = None;
                settled.entity_id = Some(id.clone());
                settled.entity_name = Some(name.clone());
            }
            IdempotencyStatus::Failed => {
                let (Some(at), Some(status), Some(message)) =
                    (next.failed_at, next.error_http_status, &next.error_message)
                else {
                    return None;
                };
                settled.status = IdempotencyStatus::Failed;
                settled.failed_at = Some(at);
                settled.error_http_status = Some(status);
                settled.error_message = Some(message.clone());
                settled.committed_at = None;
                settled.entity_id = None;
                settled.entity_name = None;
            }
            IdempotencyStatus::InProgress => {
                let (None, Some(id), Some(name)) = (reserved, &next.entity_id, &next.entity_name)
                else {
                    return None;
                };
                settled.entity_id = Some(id.clone());
                settled.entity_name = Some(name.clone());
            }
        }
        Some(settled)
    }

    /// Returns the path for this marker.
    #[must_use]
    pub fn path(&self) -> String {
        Self::storage_path(self.operation, &self.idempotency_key_hash)
    }
}

/// Error canonicalizing a JSON request body for idempotency hashing.
#[derive(Debug, thiserror::Error)]
pub enum CanonicalizationError {
    /// Failed to canonicalize JSON per RFC 8785.
    #[error("Failed to canonicalize JSON: {0}")]
    Canonicalize(#[from] serde_json::Error),
}

/// Computes SHA256 hash of RFC 8785 JCS canonical JSON.
///
/// # Errors
///
/// Returns an error if the JSON value cannot be canonicalized.
pub fn canonical_request_hash(
    value: &serde_json::Value,
) -> std::result::Result<String, CanonicalizationError> {
    let canonical = serde_jcs::to_string(value)?;
    let mut hasher = Sha256::new();
    hasher.update(canonical.as_bytes());
    Ok(hex::encode(hasher.finalize()))
}

/// Error validating an idempotency key.
#[derive(Debug, thiserror::Error)]
pub enum IdempotencyKeyError {
    /// Key is not a valid UUID.
    #[error("Idempotency-Key must be a valid UUID")]
    InvalidFormat,

    /// Key has a non-RFC4122 variant.
    #[error("Idempotency-Key must use RFC4122 variant, found {found_variant:?}")]
    InvalidVariant {
        /// The variant found in the UUID.
        found_variant: uuid::Variant,
    },

    /// Key is not in canonical string form.
    #[error("Idempotency-Key must be a canonical lowercase UUID string")]
    NotCanonical,

    /// Key is not `UUIDv7`.
    #[error("Idempotency-Key must be UUIDv7 (RFC 9562), found version {found_version}")]
    NotUuidV7 {
        /// The version number found.
        found_version: usize,
    },
}

/// Validates that an idempotency key is a valid `UUIDv7`.
///
/// Per design: Idempotency-Key must be `UUIDv7` (RFC 9562) in canonical string form.
///
/// # Errors
///
/// Returns an error if the key is not a valid `UUIDv7`.
pub fn validate_uuidv7(key: &str) -> std::result::Result<uuid::Uuid, IdempotencyKeyError> {
    let uuid = uuid::Uuid::parse_str(key).map_err(|_| IdempotencyKeyError::InvalidFormat)?;

    if uuid.get_variant() != uuid::Variant::RFC4122 {
        return Err(IdempotencyKeyError::InvalidVariant {
            found_variant: uuid.get_variant(),
        });
    }

    // UUIDv7 has version nibble = 7 (bits 48-51)
    let version = uuid.get_version_num();
    if version != 7 {
        return Err(IdempotencyKeyError::NotUuidV7 {
            found_version: version,
        });
    }

    if uuid.to_string() != key {
        return Err(IdempotencyKeyError::NotCanonical);
    }

    Ok(uuid)
}

/// Object version for CAS operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectVersion(String);

impl ObjectVersion {
    /// Creates a new object version.
    #[must_use]
    pub fn new(version: impl Into<String>) -> Self {
        Self(version.into())
    }

    /// Returns the version as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Result of attempting to claim an idempotency marker.
#[derive(Debug, Clone)]
pub enum ClaimResult {
    /// Successfully claimed the marker (first claim).
    Success {
        /// Version of the written marker.
        version: ObjectVersion,
    },
    /// Marker already exists (duplicate claim).
    Exists {
        /// The existing marker (boxed to reduce enum size).
        marker: Box<CatalogIdempotencyMarker>,
        /// Version of the existing marker.
        version: ObjectVersion,
    },
}

/// Result of a finalize operation.
#[derive(Debug, Clone)]
pub enum FinalizeResult {
    /// Successfully finalized the marker.
    Success {
        /// New version after finalization.
        version: ObjectVersion,
    },
    /// Version mismatch (another process finalized first).
    Conflict {
        /// Current version that caused the conflict.
        current_version: ObjectVersion,
    },
}

/// Result of a takeover attempt.
#[derive(Debug, Clone)]
pub enum TakeoverResult {
    /// Successfully took over the stale marker.
    Success {
        /// The refreshed marker.
        marker: CatalogIdempotencyMarker,
        /// New version after takeover.
        version: ObjectVersion,
    },
    /// CAS failed - marker was modified concurrently.
    RaceDetected {
        /// Current marker state after the race.
        current_marker: Box<CatalogIdempotencyMarker>,
        /// Current version.
        current_version: ObjectVersion,
    },
    /// The marker is not the claimant's to take over: it is not a stale
    /// in-progress claim of the same request, or it is bound and the
    /// claimant does not show the same binding with a permit for the
    /// store's scope (ADR-045 section 7.1). Nothing about the marker is
    /// returned.
    Conflict,
}

/// Trait for idempotency marker storage operations.
#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    /// Claims an idempotency marker (write with `DoesNotExist` precondition).
    async fn claim(&self, marker: &CatalogIdempotencyMarker) -> Result<ClaimResult>;

    /// Loads an existing marker.
    async fn load(
        &self,
        operation: CatalogOperation,
        idempotency_key_hash: &str,
    ) -> Result<Option<(CatalogIdempotencyMarker, ObjectVersion)>>;

    /// Updates a marker with CAS (to finalize as committed/failed, or to
    /// record its reserved entity).
    ///
    /// `marker` names the outcome. The store writes the marker it builds
    /// from the one it holds at `expected_version` and that outcome, which
    /// must be a named transition out of `InProgress`, and refuses any other
    /// edit. A conflict reports the version the marker is at now.
    async fn finalize(
        &self,
        marker: &CatalogIdempotencyMarker,
        expected_version: &ObjectVersion,
    ) -> Result<FinalizeResult>;

    /// Takes over a stale `InProgress` marker using CAS.
    ///
    /// `claimant` is the caller's claim: the store takes the marker over
    /// only when it is stale under `stale_timeout` and claims the same
    /// request, and, when it is bound, only for a claimant that shows the
    /// same binding with a permit for the store's scope. Otherwise it
    /// returns [`TakeoverResult::Conflict`].
    async fn takeover(
        &self,
        claimant: &CatalogIdempotencyMarker,
        expected_version: &ObjectVersion,
        stale_timeout: chrono::Duration,
    ) -> Result<TakeoverResult>;
}

/// Where a stored marker stands against the version a write expects.
enum AtVersion {
    /// The marker is at the expected version.
    Held(CatalogIdempotencyMarker),
    /// It is not: the version it is at now, empty when it is missing, as the
    /// backend's own conditional write reports it.
    Moved(ObjectVersion),
}

/// Implementation of `IdempotencyStore` using `StorageBackend`.
pub struct IdempotencyStoreImpl<S> {
    storage: Arc<S>,
    /// The scope of the storage the store writes into, taken from its
    /// [`arco_core::ScopedStorage`] handle. A store without one refuses
    /// every write of a bound marker.
    scope: Option<arco_core::AuthorityScope>,
}

impl<S: StorageBackend> IdempotencyStoreImpl<S> {
    /// Creates an idempotency store over a backend whose scope it does not
    /// know: it reads every marker, and refuses every write of a bound one.
    #[must_use]
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            scope: None,
        }
    }

    /// The marker at exactly `expected_version`, or the version it is at
    /// now.
    async fn load_at(
        &self,
        operation: CatalogOperation,
        idempotency_key_hash: &str,
        expected_version: &ObjectVersion,
    ) -> Result<AtVersion> {
        Ok(match self.load(operation, idempotency_key_hash).await? {
            Some((marker, version)) if &version == expected_version => AtVersion::Held(marker),
            Some((_, version)) => AtVersion::Moved(version),
            None => AtVersion::Moved(ObjectVersion::new(String::new())),
        })
    }

    /// Whether `claimant` may take over, or learn about, the stored marker
    /// (ADR-045 section 7.1): an unbound marker is any claimant's, and a
    /// bound one only a claimant's that shows the same binding with a permit
    /// for this store's scope, which is then the binding's scope too.
    fn claimant_sees(
        &self,
        claimant: &CatalogIdempotencyMarker,
        stored: &CatalogIdempotencyMarker,
    ) -> bool {
        stored.binding.as_deref().is_none_or(|binding| {
            claimant.binding.as_deref() == Some(binding)
                && self
                    .scope
                    .as_ref()
                    .is_some_and(|scope| claimant.binding_introduced_for(scope))
        })
    }

    /// The current marker after a lost takeover race, when it is a claim of
    /// the claimant's own request that the claimant may see; otherwise the
    /// conflict, which returns nothing about it. `reported` is the version the
    /// backend's conditional write reported, if it got that far.
    async fn race_detected(
        &self,
        claimant: &CatalogIdempotencyMarker,
        reported: Option<ObjectVersion>,
    ) -> Result<TakeoverResult> {
        match self
            .load(claimant.operation, &claimant.idempotency_key_hash)
            .await?
        {
            // The winner is disclosed only to a claim of the same request
            // that may see it, as on the version-matched path.
            Some((current_marker, _))
                if !self.claimant_sees(claimant, &current_marker)
                    || !claimant.claims(&current_marker) =>
            {
                Ok(TakeoverResult::Conflict)
            }
            Some((current_marker, current_version)) => Ok(TakeoverResult::RaceDetected {
                current_marker: Box::new(current_marker),
                current_version: reported.unwrap_or(current_version),
            }),
            None => Err(CatalogError::InvariantViolation {
                message: "Marker disappeared during takeover".to_string(),
            }),
        }
    }

    /// The marker a finalize writes, built by the store from the predecessor
    /// it holds at the expected version and the outcome the caller's
    /// `replacement` names (ADR-045 section 14.3). The caller supplies only
    /// the outcome:
    ///
    /// - it must be a named transition out of `InProgress` (committing,
    ///   failing, or reserving an entity while none is reserved);
    /// - a binding is kept byte for byte, which needs no permit in this
    ///   store's own scope, or introduced on an unbound marker with a permit
    ///   for this store's scope, and is never erased or changed;
    /// - the replacement must be exactly that marker, so any other edit (a
    ///   reset start time, a swapped reservation, another request hash) is
    ///   refused, as is any bound write in a store without a scope.
    fn settle(
        &self,
        predecessor: &CatalogIdempotencyMarker,
        replacement: &CatalogIdempotencyMarker,
    ) -> Result<CatalogIdempotencyMarker> {
        let mut settled = predecessor
            .transition_to(replacement)
            .ok_or_else(unnamed_transition)?;
        match (
            predecessor.binding.as_deref(),
            replacement.binding.as_deref(),
        ) {
            (None, None) => {}
            (None, Some(_)) => {
                if !self
                    .scope
                    .as_ref()
                    .is_some_and(|scope| replacement.binding_introduced_for(scope))
                {
                    return Err(unpermitted_binding());
                }
                settled.binding.clone_from(&replacement.binding);
                settled
                    .binding_permit
                    .clone_from(&replacement.binding_permit);
            }
            (Some(kept), Some(after)) => {
                if kept != after
                    || !self
                        .scope
                        .as_ref()
                        .is_some_and(|scope| kept.scope.is(scope))
                {
                    return Err(unpermitted_binding());
                }
            }
            (Some(_), None) => return Err(unpermitted_binding()),
        }
        if encode_marker(&settled)? != encode_marker(replacement)? {
            return Err(unnamed_transition());
        }
        Ok(settled)
    }
}

fn encode_marker(marker: &CatalogIdempotencyMarker) -> Result<serde_json::Value> {
    serde_json::to_value(marker).map_err(|e| CatalogError::InvariantViolation {
        message: format!("Failed to serialize idempotency marker: {e}"),
    })
}

fn unnamed_transition() -> CatalogError {
    CatalogError::InvariantViolation {
        message: "an idempotency marker is finalized only by committing, failing or reserving an entity for its in-progress request, changing nothing else".into(),
    }
}

impl IdempotencyStoreImpl<arco_core::ScopedStorage> {
    /// Creates an idempotency store over scoped storage. Its scope, the only
    /// scope a binding may be introduced or rewritten in, is the storage's.
    #[must_use]
    pub fn scoped(storage: arco_core::ScopedStorage) -> Self {
        let scope = Some(storage.scope().clone());
        Self {
            storage: Arc::new(storage),
            scope,
        }
    }
}

fn unpermitted_binding() -> CatalogError {
    CatalogError::UnsupportedAuthorityFormat {
        message: "a binding is introduced only with a new-format permit for its store's scope, and is never erased or changed".into(),
    }
}

#[async_trait]
impl<S: StorageBackend> IdempotencyStore for IdempotencyStoreImpl<S> {
    async fn claim(&self, marker: &CatalogIdempotencyMarker) -> Result<ClaimResult> {
        // A claim introduces whatever binding the marker carries.
        if marker.binding.is_some()
            && !self
                .scope
                .as_ref()
                .is_some_and(|scope| marker.binding_introduced_for(scope))
        {
            return Err(unpermitted_binding());
        }
        let path = marker.path();
        let bytes = serde_json::to_vec(marker).map_err(|e| CatalogError::InvariantViolation {
            message: format!("Failed to serialize idempotency marker: {e}"),
        })?;

        match self
            .storage
            .put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(ClaimResult::Success {
                version: ObjectVersion::new(version),
            }),
            Ok(WriteResult::PreconditionFailed { current_version }) => {
                // Marker exists - load it to return
                let existing = self
                    .load(marker.operation, &marker.idempotency_key_hash)
                    .await?;
                match existing {
                    Some((existing_marker, _)) => Ok(ClaimResult::Exists {
                        marker: Box::new(existing_marker),
                        version: ObjectVersion::new(current_version),
                    }),
                    None => {
                        // Race condition: marker was deleted between precondition fail and load
                        Err(CatalogError::InvariantViolation {
                            message: "Idempotency marker disappeared during claim".to_string(),
                        })
                    }
                }
            }
            Err(e) => Err(CatalogError::InvariantViolation {
                message: format!("Failed to claim idempotency marker: {e}"),
            }),
        }
    }

    async fn load(
        &self,
        operation: CatalogOperation,
        idempotency_key_hash: &str,
    ) -> Result<Option<(CatalogIdempotencyMarker, ObjectVersion)>> {
        let path = CatalogIdempotencyMarker::storage_path(operation, idempotency_key_hash);

        let meta =
            self.storage
                .head(&path)
                .await
                .map_err(|e| CatalogError::InvariantViolation {
                    message: format!("Failed to check idempotency marker existence: {e}"),
                })?;

        let Some(meta) = meta else {
            return Ok(None);
        };

        let bytes = match self.storage.get(&path).await {
            Ok(bytes) => bytes,
            // Deleted after the HEAD above: the marker is missing, which a
            // version-matched write reports as a conflict at the empty
            // version, as the backend's own conditional write does.
            Err(arco_core::Error::NotFound(_)) => return Ok(None),
            Err(e) => {
                return Err(CatalogError::InvariantViolation {
                    message: format!("Failed to read idempotency marker: {e}"),
                });
            }
        };

        let marker: CatalogIdempotencyMarker =
            serde_json::from_slice(&bytes).map_err(|e| CatalogError::InvariantViolation {
                message: format!("Failed to parse idempotency marker: {e}"),
            })?;

        Ok(Some((marker, ObjectVersion::new(meta.version))))
    }

    async fn finalize(
        &self,
        marker: &CatalogIdempotencyMarker,
        expected_version: &ObjectVersion,
    ) -> Result<FinalizeResult> {
        let predecessor = match self
            .load_at(
                marker.operation,
                &marker.idempotency_key_hash,
                expected_version,
            )
            .await?
        {
            AtVersion::Held(predecessor) => predecessor,
            AtVersion::Moved(current_version) => {
                return Ok(FinalizeResult::Conflict { current_version });
            }
        };
        // The store writes the marker it builds from what it holds, never
        // the caller's copy.
        let settled = self.settle(&predecessor, marker)?;
        let path = settled.path();
        let bytes = serde_json::to_vec(&settled).map_err(|e| CatalogError::InvariantViolation {
            message: format!("Failed to serialize idempotency marker: {e}"),
        })?;

        let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());

        match self
            .storage
            .put(&path, Bytes::from(bytes), precondition)
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(FinalizeResult::Success {
                version: ObjectVersion::new(version),
            }),
            Ok(WriteResult::PreconditionFailed { current_version }) => {
                Ok(FinalizeResult::Conflict {
                    current_version: ObjectVersion::new(current_version),
                })
            }
            Err(e) => Err(CatalogError::InvariantViolation {
                message: format!("Failed to finalize idempotency marker: {e}"),
            }),
        }
    }

    async fn takeover(
        &self,
        claimant: &CatalogIdempotencyMarker,
        expected_version: &ObjectVersion,
        stale_timeout: chrono::Duration,
    ) -> Result<TakeoverResult> {
        // The takeover is built from the predecessor the store holds at the
        // expected version, never from the claimant's copy (ADR-045 section
        // 7.1). The store itself checks that the predecessor is a stale claim
        // of the claimant's request, and that a bound one is the claimant's:
        // the same binding, shown with a permit for this store's scope. An
        // unbound predecessor gains the claimant's binding only with such a
        // permit.
        let predecessor = match self
            .load_at(
                claimant.operation,
                &claimant.idempotency_key_hash,
                expected_version,
            )
            .await?
        {
            AtVersion::Held(predecessor) => predecessor,
            AtVersion::Moved(_) => return self.race_detected(claimant, None).await,
        };
        if !self.claimant_sees(claimant, &predecessor)
            || !claimant.claims(&predecessor)
            || !predecessor.is_stale(stale_timeout)
        {
            return Ok(TakeoverResult::Conflict);
        }
        let mut refreshed = CatalogIdempotencyMarker::new_in_progress(
            predecessor.idempotency_key.clone(),
            predecessor.operation,
            predecessor.request_hash.clone(),
        )
        .reserve_entity_options(
            predecessor.entity_id.clone(),
            predecessor.entity_name.clone(),
        );
        match (&predecessor.binding, &claimant.binding) {
            // The claimant showed this binding with a permit for this
            // store's scope (`claimant_sees`); it is kept byte for byte.
            (Some(stored), _) => {
                refreshed.binding = Some(stored.clone());
                refreshed
                    .binding_permit
                    .clone_from(&claimant.binding_permit);
            }
            (None, Some(_)) => {
                if !self
                    .scope
                    .as_ref()
                    .is_some_and(|scope| claimant.binding_introduced_for(scope))
                {
                    return Err(unpermitted_binding());
                }
                refreshed.binding.clone_from(&claimant.binding);
                refreshed
                    .binding_permit
                    .clone_from(&claimant.binding_permit);
            }
            (None, None) => {}
        }
        let path = refreshed.path();
        let bytes =
            serde_json::to_vec(&refreshed).map_err(|e| CatalogError::InvariantViolation {
                message: format!("Failed to serialize idempotency marker: {e}"),
            })?;

        let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());

        match self
            .storage
            .put(&path, Bytes::from(bytes), precondition)
            .await
        {
            Ok(WriteResult::Success { version }) => Ok(TakeoverResult::Success {
                marker: refreshed,
                version: ObjectVersion::new(version),
            }),
            Ok(WriteResult::PreconditionFailed { current_version }) => {
                self.race_detected(claimant, Some(ObjectVersion::new(current_version)))
                    .await
            }
            Err(e) => Err(CatalogError::InvariantViolation {
                message: format!("Failed to takeover stale marker: {e}"),
            }),
        }
    }
}

/// What a stored marker means for a request with the same key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkerStanding {
    /// It belongs to another request or caller: a conflict.
    OtherRequest,
    /// An attempt of this request may still be running.
    InProgress,
    /// An attempt of this request stopped. The request may take it over.
    Abandoned,
    /// This request has an outcome, which answers it.
    Settled,
}

/// Result of checking idempotency for a request.
#[derive(Debug)]
pub enum IdempotencyCheck {
    /// No idempotency key provided - proceed without idempotency tracking.
    NoKey,
    /// New request - proceed with operation, marker claimed.
    Proceed {
        /// The claimed marker.
        marker: CatalogIdempotencyMarker,
        /// Version of the marker for finalization.
        version: ObjectVersion,
    },
    /// Idempotent replay - return cached success response.
    Replay {
        /// Entity ID from the original operation.
        entity_id: String,
        /// Entity name from the original operation.
        entity_name: String,
    },
    /// Conflict - same key used with different request payload.
    Conflict,
    /// Previous request failed - return cached error.
    PreviousFailed {
        /// HTTP status of the original failure.
        http_status: u16,
        /// Error message from the original failure.
        message: String,
    },
    /// Previous request still in progress.
    InProgress {
        /// When the in-progress request started (for Retry-After calculation).
        started_at: DateTime<Utc>,
    },
    /// Previous request is stale and carries reserved entity ownership proof.
    StaleReserved {
        /// Stale marker to repair or refresh.
        marker: Box<CatalogIdempotencyMarker>,
        /// Version of the stale marker for CAS repair.
        version: ObjectVersion,
    },
}

/// Checks idempotency for a catalog DDL request.
///
/// # Errors
///
/// Returns an error if the idempotency key is invalid or storage operations fail.
pub async fn check_idempotency<S: StorageBackend>(
    store: &IdempotencyStoreImpl<S>,
    idempotency_key: Option<&str>,
    operation: CatalogOperation,
    request_hash: &str,
    stale_timeout: chrono::Duration,
) -> Result<IdempotencyCheck> {
    check_idempotency_bound(
        store,
        idempotency_key,
        operation,
        request_hash,
        stale_timeout,
        ReplayBindings::default(),
    )
    .await
}

/// The caller bindings of one idempotency check (ADR-045 section 7.1).
#[derive(Debug, Clone, Default)]
pub struct ReplayBindings {
    /// The binding the request would write, used to check an existing bound
    /// marker. `None` when the request has no principal.
    pub request: Option<arco_core::ReplayBinding>,
    /// The binding a new marker carries: the request binding, with the
    /// new-format permit for its scope, once the scope's format-capability
    /// marker is active; otherwise `None`.
    pub record: Option<PermittedBinding>,
}

/// Checks idempotency for a catalog DDL request with caller bindings.
///
/// An existing bound marker answers only `bindings.request`; any other retry
/// is [`IdempotencyCheck::Conflict`]. A new marker carries `bindings.record`.
///
/// # Errors
///
/// Returns an error if the idempotency key is invalid or storage operations fail.
pub async fn check_idempotency_bound<S: StorageBackend>(
    store: &IdempotencyStoreImpl<S>,
    idempotency_key: Option<&str>,
    operation: CatalogOperation,
    request_hash: &str,
    stale_timeout: chrono::Duration,
    bindings: ReplayBindings,
) -> Result<IdempotencyCheck> {
    let op_str = operation.as_str();

    let Some(key) = idempotency_key else {
        record_idempotency_check(op_str, "no_key");
        return Ok(IdempotencyCheck::NoKey);
    };

    validate_uuidv7(key).map_err(|e| CatalogError::Validation {
        message: e.to_string(),
    })?;

    let mut marker = CatalogIdempotencyMarker::new_in_progress(
        key.to_string(),
        operation,
        request_hash.to_string(),
    );
    if let Some(record) = &bindings.record {
        marker = marker.bind(record.clone());
    }

    match store.claim(&marker).await? {
        ClaimResult::Success { version } => {
            record_idempotency_check(op_str, "proceed");
            Ok(IdempotencyCheck::Proceed { marker, version })
        }
        ClaimResult::Exists {
            marker: existing,
            version: existing_version,
        } => {
            // A claimant whose binding differs (or that has none) never
            // matches a bound marker, so a bound marker is never answered,
            // taken over or replaced for it.
            let standing =
                existing.standing(request_hash, bindings.request.as_ref(), stale_timeout);
            if standing == MarkerStanding::OtherRequest {
                record_idempotency_check(op_str, "conflict");
                return Ok(IdempotencyCheck::Conflict);
            }
            // The claim this request passes on carries its own permitted
            // binding whenever it has one. A stale unbound claim taken over
            // after the scope's marker is bound to the request that takes it
            // over (introducing the binding with its permit). A bound one
            // already admits this request, so its binding equals the
            // request's; the store keeps it byte for byte and itself checks,
            // before any rewrite, that the claimant shows it with a permit
            // for the store's scope.
            let mut existing = *existing;
            if let Some(record) = &bindings.record {
                existing = existing.bind(record.clone());
            }
            let existing = Box::new(existing);

            match standing {
                MarkerStanding::Abandoned | MarkerStanding::InProgress => {
                    if standing == MarkerStanding::Abandoned {
                        if existing.has_reserved_entity() {
                            record_idempotency_check(op_str, "stale_reserved");
                            return Ok(IdempotencyCheck::StaleReserved {
                                marker: existing,
                                version: existing_version,
                            });
                        }
                        tracing::warn!(
                            idempotency_key = %key,
                            operation = ?operation,
                            started_at = %existing.started_at,
                            "Taking over stale in-progress idempotency marker"
                        );
                        match store
                            .takeover(&existing, &existing_version, stale_timeout)
                            .await?
                        {
                            TakeoverResult::Success {
                                marker: refreshed,
                                version,
                            } => {
                                record_idempotency_takeover(op_str, "success");
                                record_idempotency_check(op_str, "proceed");
                                Ok(IdempotencyCheck::Proceed {
                                    marker: refreshed,
                                    version,
                                })
                            }
                            TakeoverResult::RaceDetected { current_marker, .. } => {
                                record_idempotency_takeover(op_str, "race_detected");
                                // The winner of the race may be another
                                // request: re-check digest and binding before
                                // disclosing anything about it.
                                if !current_marker.admits(request_hash, bindings.request.as_ref()) {
                                    record_idempotency_check(op_str, "conflict");
                                    return Ok(IdempotencyCheck::Conflict);
                                }
                                handle_marker_status_with_metrics(op_str, &current_marker)
                            }
                            TakeoverResult::Conflict => {
                                record_idempotency_takeover(op_str, "conflict");
                                record_idempotency_check(op_str, "conflict");
                                Ok(IdempotencyCheck::Conflict)
                            }
                        }
                    } else {
                        record_idempotency_check(op_str, "in_progress");
                        Ok(IdempotencyCheck::InProgress {
                            started_at: existing.started_at,
                        })
                    }
                }
                MarkerStanding::OtherRequest | MarkerStanding::Settled => {
                    handle_marker_status_with_metrics(op_str, &existing)
                }
            }
        }
    }
}

/// The refusal of a replayed create whose object this caller cannot get.
///
/// The record of a create holds the ID of the object that it made. A replay
/// answers only with that object, never with another one that has its name now
/// (ADR-054, rule 4). An object that the caller may not see answers the same, so
/// the text does not say that the object is gone, or advise to create it again.
#[must_use]
pub fn replay_target_unavailable() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 409,
        message: "The original create completed. Its object is no longer available to this \
                  caller. Use a new Idempotency-Key only for an intentional new create."
            .to_string(),
    }
}

fn handle_marker_status(marker: &CatalogIdempotencyMarker) -> Result<IdempotencyCheck> {
    match marker.status {
        IdempotencyStatus::InProgress => Ok(IdempotencyCheck::InProgress {
            started_at: marker.started_at,
        }),
        IdempotencyStatus::Committed => match (&marker.entity_id, &marker.entity_name) {
            (Some(id), Some(name)) => Ok(IdempotencyCheck::Replay {
                entity_id: id.clone(),
                entity_name: name.clone(),
            }),
            _ => Err(CatalogError::InvariantViolation {
                message: "Committed marker missing entity info".to_string(),
            }),
        },
        IdempotencyStatus::Failed => match (marker.error_http_status, &marker.error_message) {
            (Some(status), Some(msg)) => Ok(IdempotencyCheck::PreviousFailed {
                http_status: status,
                message: msg.clone(),
            }),
            _ => Err(CatalogError::InvariantViolation {
                message: "Failed marker missing error info".to_string(),
            }),
        },
    }
}

fn handle_marker_status_with_metrics(
    operation: &str,
    marker: &CatalogIdempotencyMarker,
) -> Result<IdempotencyCheck> {
    let result = handle_marker_status(marker)?;
    match &result {
        IdempotencyCheck::InProgress { .. } => record_idempotency_check(operation, "in_progress"),
        IdempotencyCheck::Replay { .. } => record_idempotency_check(operation, "replay"),
        IdempotencyCheck::PreviousFailed { .. } => {
            record_idempotency_check(operation, "previous_failed");
        }
        _ => {}
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A named edit of a stored record's JSON.
    type Mutation = fn(&mut serde_json::Value);
    use arco_core::storage::MemoryBackend;

    #[test]
    fn test_hash_key_deterministic() {
        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let hash1 = CatalogIdempotencyMarker::hash_key(key);
        let hash2 = CatalogIdempotencyMarker::hash_key(key);
        assert_eq!(hash1, hash2);
        assert_eq!(hash1.len(), 64);
    }

    #[test]
    fn test_storage_path_format() {
        let key_hash = "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890";
        let path =
            CatalogIdempotencyMarker::storage_path(CatalogOperation::CreateNamespace, key_hash);
        let expected = format!("{CATALOG_IDEMPOTENCY_PREFIX}/create_namespace/ab/{key_hash}.json");
        assert_eq!(path, expected);
    }

    #[test]
    fn test_marker_state_transitions() {
        let marker = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-000000000001".to_string(),
            CatalogOperation::CreateNamespace,
            "request_hash".to_string(),
        );
        assert_eq!(marker.status, IdempotencyStatus::InProgress);
        assert!(marker.committed_at.is_none());

        let committed = marker.finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        assert_eq!(committed.status, IdempotencyStatus::Committed);
        assert!(committed.committed_at.is_some());
        assert!(committed.failed_at.is_none());
        assert_eq!(committed.entity_id, Some("ns_001".to_string()));
        assert_eq!(committed.entity_name, Some("my-namespace".to_string()));
    }

    #[test]
    fn test_marker_finalize_failed() {
        let marker = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-000000000001".to_string(),
            CatalogOperation::RegisterTable,
            "request_hash".to_string(),
        );

        let failed = marker.finalize_failed(409, "Table already exists".to_string());
        assert_eq!(failed.status, IdempotencyStatus::Failed);
        assert!(failed.failed_at.is_some());
        assert_eq!(failed.error_http_status, Some(409));
        assert_eq!(
            failed.error_message,
            Some("Table already exists".to_string())
        );
        assert!(failed.committed_at.is_none());
        assert!(failed.entity_id.is_none());
    }

    #[test]
    fn test_marker_serialization_roundtrip() {
        let marker = CatalogIdempotencyMarker::new_in_progress(
            "key".to_string(),
            CatalogOperation::CreateNamespace,
            "hash".to_string(),
        );
        let json = serde_json::to_string(&marker).expect("serialize");
        let parsed: CatalogIdempotencyMarker = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(marker.idempotency_key, parsed.idempotency_key);
        assert_eq!(marker.status, parsed.status);
        assert_eq!(marker.operation, parsed.operation);
    }

    #[test]
    fn test_validate_uuidv7_valid() {
        // Valid UUIDv7 (version nibble = 7, variant = 10xx)
        let key = "01924a7c-8d9f-7000-8000-000000000001";
        assert!(validate_uuidv7(key).is_ok());
    }

    #[test]
    fn test_validate_uuidv7_invalid_version() {
        // UUIDv4 (version nibble = 4)
        let key = "550e8400-e29b-41d4-a716-446655440000";
        assert!(validate_uuidv7(key).is_err());
    }

    #[test]
    fn test_validate_uuidv7_invalid_format() {
        let key = "not-a-uuid";
        assert!(validate_uuidv7(key).is_err());
    }

    #[test]
    fn test_canonical_hash_deterministic() {
        let request1 = serde_json::json!({
            "name": "my-namespace",
            "description": "A test namespace"
        });
        let request2 = serde_json::json!({
            "description": "A test namespace",
            "name": "my-namespace"
        });
        // Same content with different key order should produce same hash
        let hash1 = canonical_request_hash(&request1).expect("canonical hash");
        let hash2 = canonical_request_hash(&request2).expect("canonical hash");
        assert_eq!(hash1, hash2);
        assert_eq!(hash1.len(), 64); // SHA256 hex is 64 chars
    }

    #[test]
    fn test_canonical_hash_different_content() {
        let request1 = serde_json::json!({"name": "ns1"});
        let request2 = serde_json::json!({"name": "ns2"});
        let hash1 = canonical_request_hash(&request1).expect("canonical hash");
        let hash2 = canonical_request_hash(&request2).expect("canonical hash");
        assert_ne!(hash1, hash2);
    }

    #[tokio::test]
    async fn test_idempotency_store_claim() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let marker = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-000000000001".to_string(),
            CatalogOperation::CreateNamespace,
            "request_hash".to_string(),
        );

        // First claim succeeds
        let result = store.claim(&marker).await.expect("claim");
        assert!(matches!(result, ClaimResult::Success { .. }));

        // Second claim finds existing
        let result = store.claim(&marker).await.expect("claim");
        assert!(matches!(result, ClaimResult::Exists { .. }));
    }

    #[tokio::test]
    async fn test_idempotency_store_finalize() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let marker = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-000000000001".to_string(),
            CatalogOperation::CreateNamespace,
            "request_hash".to_string(),
        );

        let result = store.claim(&marker).await.expect("claim");
        let ClaimResult::Success { version } = result else {
            panic!("expected success");
        };

        // Finalize with correct version
        let finalized = marker.finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        let result = store
            .finalize(&finalized, &version)
            .await
            .expect("finalize");
        assert!(matches!(result, FinalizeResult::Success { .. }));

        // Load and verify
        let (loaded, _) = store
            .load(
                CatalogOperation::CreateNamespace,
                &finalized.idempotency_key_hash,
            )
            .await
            .expect("load")
            .expect("marker exists");
        assert_eq!(loaded.status, IdempotencyStatus::Committed);
        assert_eq!(loaded.entity_id, Some("ns_001".to_string()));
    }

    #[tokio::test]
    async fn test_idempotency_store_finalize_conflict() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let marker = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-000000000001".to_string(),
            CatalogOperation::CreateNamespace,
            "request_hash".to_string(),
        );

        let result = store.claim(&marker).await.expect("claim");
        let ClaimResult::Success { .. } = result else {
            panic!("expected success");
        };

        let finalized = marker.finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        let stale_version = ObjectVersion::new("stale");
        let result = store
            .finalize(&finalized, &stale_version)
            .await
            .expect("finalize");
        assert!(matches!(result, FinalizeResult::Conflict { .. }));
    }

    #[tokio::test]
    async fn test_check_idempotency_no_key() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let result = check_idempotency(
            &store,
            None,
            CatalogOperation::CreateNamespace,
            "hash",
            DEFAULT_STALE_TIMEOUT,
        )
        .await
        .expect("check");
        assert!(matches!(result, IdempotencyCheck::NoKey));
    }

    #[tokio::test]
    async fn test_check_idempotency_new_request() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let result = check_idempotency(
            &store,
            Some("01924a7c-8d9f-7000-8000-000000000001"),
            CatalogOperation::CreateNamespace,
            "hash",
            DEFAULT_STALE_TIMEOUT,
        )
        .await
        .expect("check");
        assert!(matches!(result, IdempotencyCheck::Proceed { .. }));
    }

    #[tokio::test]
    async fn test_check_idempotency_replay() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let hash = "test_hash";

        // First request - claim and finalize
        let marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateNamespace,
            hash.to_string(),
        );
        let result = store.claim(&marker).await.expect("claim");
        let ClaimResult::Success { version } = result else {
            panic!("expected success");
        };
        let finalized = marker.finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        store
            .finalize(&finalized, &version)
            .await
            .expect("finalize");

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateNamespace,
            hash,
            DEFAULT_STALE_TIMEOUT,
        )
        .await
        .expect("check");
        let IdempotencyCheck::Replay {
            entity_id,
            entity_name,
        } = result
        else {
            panic!("expected Replay, got {result:?}");
        };
        assert_eq!(entity_id, "ns_001");
        assert_eq!(entity_name, "my-namespace");
    }

    fn review_binding(principal: &str) -> arco_core::ReplayBinding {
        arco_core::ReplayBinding::new(
            &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
            principal,
            "create_catalog",
            "rh",
        )
        .expect("binding")
    }

    /// The bindings of a request by `principal` in a scope whose marker is
    /// active.
    fn post_marker(principal: &str) -> ReplayBindings {
        ReplayBindings {
            request: Some(review_binding(principal)),
            record: Some(permitted(review_binding(principal))),
        }
    }

    /// A store over scoped storage for the review scope on `backend`, so it
    /// can introduce a permitted binding of that scope.
    fn scoped<B: StorageBackend + 'static>(
        backend: Arc<B>,
    ) -> IdempotencyStoreImpl<arco_core::ScopedStorage> {
        let backend: Arc<dyn StorageBackend> = backend;
        IdempotencyStoreImpl::scoped(
            arco_core::ScopedStorage::new(backend, "acme", "analytics").expect("scope"),
        )
    }

    /// `binding` with a new-format permit for its scope, as after the marker.
    fn permitted(binding: arco_core::ReplayBinding) -> PermittedBinding {
        let scope = arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope");
        PermittedBinding::new(binding, &crate::authz::formats::test_permit(&scope))
            .expect("permitted")
    }

    const REVIEW_KEY: &str = "01924a7c-8d9f-7000-8000-0000000000e1";

    /// Rewrites the stored marker so it is stale.
    async fn make_stale(storage: &Arc<MemoryBackend>) {
        let path = format!(
            "tenant=acme/workspace=analytics/{}",
            CatalogIdempotencyMarker::storage_path(
                CatalogOperation::CreateCatalog,
                &CatalogIdempotencyMarker::hash_key(REVIEW_KEY),
            )
        );
        let mut marker: CatalogIdempotencyMarker =
            serde_json::from_slice(&storage.get(&path).await.expect("marker")).expect("decode");
        marker.started_at -= DEFAULT_STALE_TIMEOUT + chrono::Duration::seconds(1);
        storage
            .put(
                &path,
                Bytes::from(serde_json::to_vec(&marker).expect("encode")),
                WritePrecondition::None,
            )
            .await
            .expect("rewrite");
    }

    async fn check(
        store: &IdempotencyStoreImpl<impl StorageBackend>,
        bindings: ReplayBindings,
    ) -> IdempotencyCheck {
        check_idempotency_bound(
            store,
            Some(REVIEW_KEY),
            CatalogOperation::CreateCatalog,
            "rh",
            DEFAULT_STALE_TIMEOUT,
            bindings,
        )
        .await
        .expect("check")
    }

    /// Review round 2, blocker 1: a stale bound claim keeps its binding when
    /// its own principal takes it over, so the finalized receipt still
    /// refuses a replay by a different principal. P2a review round 6
    /// (blocker 2): the takeover goes through the store's own check, so the
    /// principal's request takes it over only by showing its binding with a
    /// permit; the same binding without one admits the claim but is refused.
    #[tokio::test]
    async fn a_taken_over_stale_claim_keeps_its_binding() {
        let storage = Arc::new(MemoryBackend::new());
        let store = scoped(Arc::clone(&storage));
        let IdempotencyCheck::Proceed { .. } = check(&store, post_marker("alice")).await else {
            panic!("first claim");
        };
        make_stale(&storage).await;
        let marker_path = format!(
            "tenant=acme/workspace=analytics/{}",
            CatalogIdempotencyMarker::storage_path(
                CatalogOperation::CreateCatalog,
                &CatalogIdempotencyMarker::hash_key(REVIEW_KEY),
            )
        );
        let stale = storage.get(&marker_path).await.expect("marker");

        // A different principal cannot take over the bound stale claim.
        assert!(matches!(
            check(&store, post_marker("bob")).await,
            IdempotencyCheck::Conflict
        ));
        // Neither can alice's binding without a permit.
        let unpermitted = ReplayBindings {
            request: Some(review_binding("alice")),
            record: None,
        };
        assert!(matches!(
            check(&store, unpermitted).await,
            IdempotencyCheck::Conflict
        ));
        assert_eq!(
            storage.get(&marker_path).await.expect("marker"),
            stale,
            "nothing is rewritten"
        );
        // Alice's retry takes it over; the refreshed marker stays bound.
        let IdempotencyCheck::Proceed { marker, version } =
            check(&store, post_marker("alice")).await
        else {
            panic!("takeover");
        };
        assert_eq!(
            marker.binding.as_deref().map(|b| b.principal_id.as_str()),
            Some("alice")
        );
        store
            .finalize(
                &marker.finalize_committed("cat-1".into(), "sales".into()),
                &version,
            )
            .await
            .expect("finalize");

        assert!(matches!(
            check(&store, post_marker("bob")).await,
            IdempotencyCheck::Conflict
        ));
        let anonymous = ReplayBindings::default();
        assert!(matches!(
            check(&store, anonymous).await,
            IdempotencyCheck::Conflict
        ));
        assert!(matches!(
            check(&store, post_marker("alice")).await,
            IdempotencyCheck::Replay { .. }
        ));
    }

    /// A stale unbound (pre-marker) claim taken over after the marker is
    /// bound to the request that takes it over.
    #[tokio::test]
    async fn a_stale_unbound_claim_taken_over_after_the_marker_is_bound() {
        let storage = Arc::new(MemoryBackend::new());
        let store = scoped(Arc::clone(&storage));
        let IdempotencyCheck::Proceed { .. } = check(&store, ReplayBindings::default()).await
        else {
            panic!("pre-marker claim");
        };
        make_stale(&storage).await;
        let IdempotencyCheck::Proceed { marker, version } =
            check(&store, post_marker("alice")).await
        else {
            panic!("takeover");
        };
        assert_eq!(
            marker.binding.as_deref().map(|b| b.principal_id.as_str()),
            Some("alice")
        );
        store
            .finalize(
                &marker.finalize_committed("cat-1".into(), "sales".into()),
                &version,
            )
            .await
            .expect("finalize");
        assert!(matches!(
            check(&store, post_marker("bob")).await,
            IdempotencyCheck::Conflict
        ));
    }

    /// Writes a competing marker, bound to `winner`, just before the
    /// takeover's conditional write: a controlled takeover race.
    struct TakeoverRaceBackend {
        inner: Arc<MemoryBackend>,
        winner: CatalogIdempotencyMarker,
        armed: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl StorageBackend for TakeoverRaceBackend {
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
            if matches!(precondition, WritePrecondition::MatchesVersion(_))
                && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                let winner = Bytes::from(serde_json::to_vec(&self.winner).expect("encode"));
                self.inner
                    .put(path, winner, WritePrecondition::None)
                    .await?;
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(
            &self,
            prefix: &str,
        ) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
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

    /// Review round 2, blocker 1: the loser of a takeover race re-checks the
    /// winner's digest and binding and learns nothing about another
    /// principal's request.
    #[tokio::test]
    async fn the_loser_of_a_takeover_race_rechecks_the_winners_binding() {
        let inner = Arc::new(MemoryBackend::new());
        let plain = scoped(Arc::clone(&inner));
        let IdempotencyCheck::Proceed { .. } = check(&plain, ReplayBindings::default()).await
        else {
            panic!("pre-marker claim");
        };
        make_stale(&inner).await;
        let winner = CatalogIdempotencyMarker::new_in_progress(
            REVIEW_KEY.to_string(),
            CatalogOperation::CreateCatalog,
            "rh".to_string(),
        )
        .bind(permitted(review_binding("alice")))
        .finalize_failed(400, "alice's request failed".to_string());
        let racing = scoped(Arc::new(TakeoverRaceBackend {
            inner: Arc::clone(&inner),
            winner,
            armed: std::sync::atomic::AtomicBool::new(true),
        }));
        assert!(matches!(
            check(&racing, post_marker("bob")).await,
            IdempotencyCheck::Conflict
        ));
        // Alice's own retry still learns her outcome.
        assert!(matches!(
            check(&plain, post_marker("alice")).await,
            IdempotencyCheck::PreviousFailed { .. }
        ));
    }

    /// A marker exactly as the legacy writer wrote it before ADR-045 P2.    /// A marker exactly as the legacy writer wrote it before ADR-045 P2.
    const PRE_P2_MARKER: &str = r#"{"status":"COMMITTED","idempotency_key":"01924a7c-8d9f-7000-8000-000000000001","idempotency_key_hash":"h","operation":"create_catalog","request_hash":"rh","started_at":"2026-11-01T00:00:00Z","committed_at":"2026-11-01T00:00:01Z","entity_id":"cat-1","entity_name":"sales"}"#;

    #[test]
    fn pre_p2_marker_fixtures_decode_unbound_and_re_encode_unchanged() {
        let marker: CatalogIdempotencyMarker = serde_json::from_str(PRE_P2_MARKER).expect("decode");
        assert_eq!(marker.binding(), None);
        let reencoded: serde_json::Value = serde_json::to_value(&marker).expect("encode");
        assert!(reencoded.get("binding").is_none());
        assert_eq!(
            reencoded,
            serde_json::from_str::<serde_json::Value>(PRE_P2_MARKER).expect("fixture")
        );
    }

    #[test]
    fn bound_marker_fixtures_decode_with_their_binding() {
        let binding = arco_core::ReplayBinding::new(
            &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
            "alice",
            "create_catalog",
            "rh",
        )
        .expect("binding");
        let mut value: serde_json::Value = serde_json::from_str(PRE_P2_MARKER).expect("fixture");
        value["binding"] = serde_json::to_value(&binding).expect("binding");
        let marker: CatalogIdempotencyMarker = serde_json::from_value(value).expect("decode");
        assert_eq!(marker.binding(), Some(&binding));
    }

    /// Scoped storage for `workspace` over its own backend.
    fn scoped_storage(workspace: &str) -> arco_core::ScopedStorage {
        arco_core::ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", workspace)
            .expect("scope")
    }

    fn analytics_binding(principal: &str) -> arco_core::ReplayBinding {
        arco_core::ReplayBinding::new(
            &arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope"),
            principal,
            "create_catalog",
            "rh",
        )
        .expect("binding")
    }

    /// Writes `value` as a marker, as a writer-level binary would have.
    async fn write_marker(
        storage: &arco_core::ScopedStorage,
        value: &serde_json::Value,
    ) -> (String, ObjectVersion) {
        let marker: CatalogIdempotencyMarker =
            serde_json::from_value(value.clone()).expect("decode");
        let path = marker.path();
        let WriteResult::Success { version } = storage
            .put_raw(
                &path,
                Bytes::from(serde_json::to_vec(value).expect("bytes")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("write marker")
        else {
            panic!("written");
        };
        (path, ObjectVersion::new(version))
    }

    /// ADR-045 P2a review rounds 3-5 (blockers 2 and 4): a binding is
    /// introduced only with a new-format permit whose scope is the store's,
    /// and the store's scope comes from its storage handle. With two
    /// genuinely different scoped storages, a store over scope B refuses a
    /// permit and binding for scope A; a store without a scope refuses every
    /// bound write; a decoded binding is never created. Nothing is written.
    #[tokio::test]
    async fn bindings_are_introduced_only_into_a_store_of_their_own_scope() {
        let analytics = arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope");
        let other = arco_core::AuthorityScope::workspace("acme", "other").expect("scope");
        let binding = analytics_binding("alice");
        assert!(
            PermittedBinding::new(binding.clone(), &crate::authz::formats::test_permit(&other))
                .is_err(),
            "a permit for another scope never admits the binding"
        );
        let permitted = PermittedBinding::new(
            binding.clone(),
            &crate::authz::formats::test_permit(&analytics),
        )
        .expect("permitted");
        let marker = |key: &str| {
            CatalogIdempotencyMarker::new_in_progress(
                key.into(),
                CatalogOperation::CreateCatalog,
                "rh".into(),
            )
        };
        let key = "01924a7c-8d9f-7000-8000-000000000002";

        let other_storage = scoped_storage("other");
        let other_store = IdempotencyStoreImpl::scoped(other_storage.clone());
        assert!(matches!(
            other_store
                .claim(&marker(key).bind(permitted.clone()))
                .await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        assert!(other_storage.list("").await.expect("list").is_empty());

        let analytics_storage = scoped_storage("analytics");
        let unscoped = IdempotencyStoreImpl::new(Arc::new(analytics_storage.clone()));
        assert!(matches!(
            unscoped.claim(&marker(key).bind(permitted.clone())).await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        let mut value = serde_json::to_value(marker(key)).expect("encode");
        value["binding"] = serde_json::to_value(&binding).expect("binding");
        let decoded: CatalogIdempotencyMarker = serde_json::from_value(value).expect("decode");
        let store = IdempotencyStoreImpl::scoped(analytics_storage.clone());
        assert!(matches!(
            store.claim(&decoded).await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        assert!(analytics_storage.list("").await.expect("list").is_empty());

        assert!(matches!(
            store
                .claim(&marker(key).bind(permitted))
                .await
                .expect("claim into its own scope"),
            ClaimResult::Success { .. }
        ));
    }

    /// ADR-045 P2a review round 5 (blocker 1): the store checks a caller's
    /// replacement against the marker it holds. A commit that adds a binding
    /// without a permit, replaces one or erases one is refused with the
    /// stored bytes unchanged, as is one for another request hash; one that
    /// keeps the binding byte for byte while finalizing an in-progress
    /// marker is a permit-free rewrite.
    #[tokio::test]
    async fn finalize_never_adds_replaces_or_erases_a_binding() {
        let storage = scoped_storage("analytics");
        let store = IdempotencyStoreImpl::scoped(storage.clone());
        let key = "01924a7c-8d9f-7000-8000-0000000000f2";
        let mut bound = serde_json::to_value(CatalogIdempotencyMarker::new_in_progress(
            key.into(),
            CatalogOperation::CreateCatalog,
            "rh".into(),
        ))
        .expect("encode");
        bound["binding"] = serde_json::to_value(analytics_binding("alice")).expect("binding");
        let (path, version) = write_marker(&storage, &bound).await;
        let before = storage.get_raw(&path).await.expect("bytes");
        let (decoded, _) = store
            .load(
                CatalogOperation::CreateCatalog,
                &CatalogIdempotencyMarker::hash_key(key),
            )
            .await
            .expect("load")
            .expect("marker");
        let committed = serde_json::to_value(
            decoded
                .clone()
                .finalize_committed("cat".into(), "sales".into()),
        )
        .expect("encode");
        let mutations: [(&str, Mutation); 3] = [
            ("replace the binding", |v| {
                v["binding"]["principalId"] = "bob".into();
            }),
            ("erase the binding", |v| {
                v.as_object_mut().expect("object").remove("binding");
            }),
            ("change the request hash", |v| {
                v["request_hash"] = "other".into();
            }),
        ];
        for (what, mutate) in mutations {
            let mut replacement = committed.clone();
            mutate(&mut replacement);
            let replacement: CatalogIdempotencyMarker =
                serde_json::from_value(replacement).expect("decode");
            assert!(
                store.finalize(&replacement, &version).await.is_err(),
                "{what}"
            );
            assert_eq!(
                storage.get_raw(&path).await.expect("bytes"),
                before,
                "{what}"
            );
        }

        // An unbound marker cannot gain a binding without a permit.
        let unbound_key = "01924a7c-8d9f-7000-8000-0000000000f3";
        let unbound = serde_json::to_value(CatalogIdempotencyMarker::new_in_progress(
            unbound_key.into(),
            CatalogOperation::CreateCatalog,
            "rh".into(),
        ))
        .expect("encode");
        let (unbound_path, unbound_version) = write_marker(&storage, &unbound).await;
        let unbound: CatalogIdempotencyMarker = serde_json::from_value(unbound).expect("decode");
        let mut gains =
            serde_json::to_value(unbound.finalize_committed("cat".into(), "sales".into()))
                .expect("encode");
        gains["binding"] = serde_json::to_value(analytics_binding("alice")).expect("binding");
        let gains: CatalogIdempotencyMarker = serde_json::from_value(gains).expect("decode");
        assert!(matches!(
            store.finalize(&gains, &unbound_version).await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        let stored: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(&unbound_path).await.expect("bytes"))
                .expect("json");
        assert!(stored.get("binding").is_none());

        // Finalizing it with the binding kept byte for byte is permit-free.
        assert!(matches!(
            store
                .finalize(
                    &decoded.finalize_committed("cat".into(), "sales".into()),
                    &version
                )
                .await
                .expect("finalize in place"),
            FinalizeResult::Success { .. }
        ));
        let stored: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(&path).await.expect("bytes")).expect("json");
        assert_eq!(stored["binding"], bound["binding"]);
    }

    /// ADR-045 P2a review round 6 (blocker 1): a finalize of a bound marker
    /// without a permit makes only a named transition out of `InProgress`,
    /// built by the store from the marker it holds. A same-binding
    /// replacement that resets `started_at`, swaps the reserved entity
    /// (reserving another, or committing another), keeps the marker in
    /// progress, or moves a settled marker back to `InProgress` is refused
    /// with the stored bytes unchanged. Committing the reserved entity is the
    /// one rewrite, and it keeps everything else byte for byte.
    #[tokio::test]
    async fn finalize_makes_only_a_named_transition_of_a_bound_marker() {
        let storage = scoped_storage("analytics");
        let store = IdempotencyStoreImpl::scoped(storage.clone());
        let key = "01924a7c-8d9f-7000-8000-0000000000f4";
        let mut value = serde_json::to_value(
            CatalogIdempotencyMarker::new_in_progress(
                key.into(),
                CatalogOperation::CreateCatalog,
                "rh".into(),
            )
            .reserve_entity("cat-1".into(), "sales".into()),
        )
        .expect("encode");
        value["binding"] = serde_json::to_value(analytics_binding("alice")).expect("binding");
        value["started_at"] =
            serde_json::to_value(Utc::now() - chrono::Duration::minutes(1)).expect("started_at");
        let (path, version) = write_marker(&storage, &value).await;
        let before = storage.get_raw(&path).await.expect("bytes");
        let load = || async {
            store
                .load(
                    CatalogOperation::CreateCatalog,
                    &CatalogIdempotencyMarker::hash_key(key),
                )
                .await
                .expect("load")
                .expect("marker")
        };
        let (decoded, _) = load().await;
        assert!(decoded.binding().is_some());

        let mut reset = decoded
            .clone()
            .finalize_committed("cat-1".into(), "sales".into());
        reset.started_at = Utc::now();
        let mut restarted = decoded.clone();
        restarted.started_at = Utc::now();
        let edits = [
            ("reset started_at while committing", reset),
            ("reset started_at in progress", restarted),
            (
                "reserve another entity",
                decoded
                    .clone()
                    .reserve_entity("cat-2".into(), "sales".into()),
            ),
            (
                "commit another entity",
                decoded
                    .clone()
                    .finalize_committed("cat-2".into(), "other".into()),
            ),
            ("stay in progress unchanged", decoded.clone()),
        ];
        for (what, replacement) in edits {
            assert!(
                matches!(
                    store.finalize(&replacement, &version).await,
                    Err(CatalogError::InvariantViolation { .. })
                ),
                "{what}"
            );
            assert_eq!(
                storage.get_raw(&path).await.expect("bytes"),
                before,
                "{what}"
            );
        }

        let committed = decoded
            .clone()
            .finalize_committed("cat-1".into(), "sales".into());
        let FinalizeResult::Success { version: settled } = store
            .finalize(&committed, &version)
            .await
            .expect("commit the reserved entity")
        else {
            panic!("committed");
        };
        let stored: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(&path).await.expect("bytes")).expect("json");
        assert_eq!(stored, serde_json::to_value(&committed).expect("encode"));
        assert_eq!(stored["binding"], value["binding"]);
        assert_eq!(stored["started_at"], value["started_at"]);

        // A settled marker is never moved back to a non-terminal status.
        let after = storage.get_raw(&path).await.expect("bytes");
        let (settled_marker, _) = load().await;
        let mut reopened = settled_marker;
        reopened.status = IdempotencyStatus::InProgress;
        reopened.committed_at = None;
        assert!(store.finalize(&reopened, &settled).await.is_err());
        assert_eq!(storage.get_raw(&path).await.expect("bytes"), after);
    }

    /// ADR-045 P2a review rounds 4 to 6 (blockers 1 and 2): a stale bound
    /// marker is taken over only by its own caller. This reader's claimant
    /// has no binding, so it gets the conflict and nothing is written. The
    /// public takeover refuses, with a conflict that returns nothing about
    /// the marker, a claimant without the binding, with another one, with
    /// the same binding but no permit (a copy of the stored marker), or with
    /// a binding of another scope, and the same caller while the marker is
    /// not stale. The same binding shown with a permit for the store's scope
    /// takes it over and keeps the binding verbatim.
    #[tokio::test]
    async fn a_stale_bound_marker_is_taken_over_only_by_its_own_caller() {
        let storage = scoped_storage("analytics");
        let store = IdempotencyStoreImpl::scoped(storage.clone());
        let key = "01924a7c-8d9f-7000-8000-0000000000f1";
        let mut value = serde_json::to_value(CatalogIdempotencyMarker::new_in_progress(
            key.into(),
            CatalogOperation::CreateCatalog,
            "rh".into(),
        ))
        .expect("encode");
        value["binding"] = serde_json::to_value(analytics_binding("alice")).expect("binding");
        value["started_at"] =
            serde_json::to_value(Utc::now() - chrono::Duration::hours(1)).expect("started_at");
        let (path, version) = write_marker(&storage, &value).await;
        let before = storage.get_raw(&path).await.expect("bytes");

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateCatalog,
            "rh",
            DEFAULT_STALE_TIMEOUT,
        )
        .await
        .expect("check");
        assert!(matches!(result, IdempotencyCheck::Conflict), "{result:?}");
        assert_eq!(storage.get_raw(&path).await.expect("bytes"), before);

        let analytics = arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope");
        let other = arco_core::AuthorityScope::workspace("acme", "other").expect("scope");
        let claim = || {
            CatalogIdempotencyMarker::new_in_progress(
                key.into(),
                CatalogOperation::CreateCatalog,
                "rh".into(),
            )
        };
        let permitted = |binding: arco_core::ReplayBinding, scope| {
            claim().bind(
                PermittedBinding::new(binding, &crate::authz::formats::test_permit(scope))
                    .expect("permitted"),
            )
        };
        let (stored_copy, _) = store
            .load(
                CatalogOperation::CreateCatalog,
                &CatalogIdempotencyMarker::hash_key(key),
            )
            .await
            .expect("load")
            .expect("marker");
        let other_binding = arco_core::ReplayBinding::new(&other, "alice", "create_catalog", "rh")
            .expect("binding");
        let refused = [
            ("no binding", claim()),
            (
                "another principal",
                permitted(analytics_binding("bob"), &analytics),
            ),
            ("a copy of the stored marker, without a permit", stored_copy),
            (
                "a binding of another scope",
                permitted(other_binding, &other),
            ),
        ];
        for (what, claimant) in refused {
            let result = store
                .takeover(&claimant, &version, DEFAULT_STALE_TIMEOUT)
                .await
                .expect("takeover");
            assert!(matches!(result, TakeoverResult::Conflict), "{what}");
            assert_eq!(
                storage.get_raw(&path).await.expect("bytes"),
                before,
                "{what}"
            );
        }

        // Its own caller, while the marker is not stale: the conflict.
        let alice = permitted(analytics_binding("alice"), &analytics);
        let result = store
            .takeover(&alice, &version, chrono::Duration::hours(2))
            .await
            .expect("takeover");
        assert!(matches!(result, TakeoverResult::Conflict));
        assert_eq!(storage.get_raw(&path).await.expect("bytes"), before);

        let TakeoverResult::Success { marker, .. } = store
            .takeover(&alice, &version, DEFAULT_STALE_TIMEOUT)
            .await
            .expect("takeover")
        else {
            panic!("took over");
        };
        assert_eq!(marker.binding(), Some(&analytics_binding("alice")));
        let stored: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(&path).await.expect("bytes")).expect("json");
        assert_eq!(
            stored["binding"], value["binding"],
            "the binding is kept verbatim"
        );
    }

    /// ADR-045 P2a review round 6 (blocker 4): a version-matched write that
    /// loses its race reports the winner's version, as the backend's own
    /// conditional write did before the store checked replacements, and a
    /// missing marker reports the backend's empty version.
    #[tokio::test]
    async fn a_stale_finalize_reports_the_winners_version() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage.clone());
        let key = "01924a7c-8d9f-7000-8000-0000000000f5";
        let marker = CatalogIdempotencyMarker::new_in_progress(
            key.into(),
            CatalogOperation::CreateNamespace,
            "rh".into(),
        );
        let ClaimResult::Success { version: claimed } = store.claim(&marker).await.expect("claim")
        else {
            panic!("claimed");
        };
        let FinalizeResult::Success { version: winner } = store
            .finalize(
                &marker.clone().reserve_entity("ns-1".into(), "sales".into()),
                &claimed,
            )
            .await
            .expect("reserve")
        else {
            panic!("reserved");
        };
        assert_ne!(winner, claimed);
        let result = store
            .finalize(
                &marker
                    .clone()
                    .finalize_committed("ns-1".into(), "sales".into()),
                &claimed,
            )
            .await
            .expect("finalize");
        let FinalizeResult::Conflict { current_version } = result else {
            panic!("conflict, got {result:?}");
        };
        assert_eq!(current_version, winner);

        let missing = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-0000000000f6".into(),
            CatalogOperation::CreateNamespace,
            "rh".into(),
        );
        let result = store
            .finalize(
                &missing.finalize_committed("ns-1".into(), "sales".into()),
                &claimed,
            )
            .await
            .expect("finalize");
        let FinalizeResult::Conflict { current_version } = result else {
            panic!("conflict, got {result:?}");
        };
        assert_eq!(current_version, ObjectVersion::new(String::new()));
    }

    /// ADR-045 P2a review round 7 (blocker 1): a lost takeover race
    /// discloses the winner only to a claim of the same request. The winner
    /// here is an unbound marker, committed with its entity; a claimant of
    /// another request hash under the same key, whose expected version is
    /// stale, gets the conflict and nothing about it, while the winner's own
    /// request still learns its outcome.
    #[tokio::test]
    async fn a_lost_takeover_race_discloses_the_winner_only_to_its_own_request() {
        let store = IdempotencyStoreImpl::new(Arc::new(MemoryBackend::new()));
        let key = "01924a7c-8d9f-7000-8000-0000000000f7";
        let claim = |request_hash: &str| {
            let mut marker = CatalogIdempotencyMarker::new_in_progress(
                key.into(),
                CatalogOperation::CreateNamespace,
                request_hash.into(),
            );
            marker.started_at = Utc::now() - chrono::Duration::minutes(10);
            marker
        };
        let winner = claim("rh");
        let ClaimResult::Success { version: claimed } = store.claim(&winner).await.expect("claim")
        else {
            panic!("claimed");
        };
        let FinalizeResult::Success { .. } = store
            .finalize(
                &winner
                    .clone()
                    .finalize_committed("ns-1".into(), "sales".into()),
                &claimed,
            )
            .await
            .expect("finalize")
        else {
            panic!("the winner commits");
        };

        let result = store
            .takeover(&claim("other"), &claimed, DEFAULT_STALE_TIMEOUT)
            .await
            .expect("takeover");
        assert!(matches!(result, TakeoverResult::Conflict), "{result:?}");

        let TakeoverResult::RaceDetected { current_marker, .. } = store
            .takeover(&winner, &claimed, DEFAULT_STALE_TIMEOUT)
            .await
            .expect("takeover")
        else {
            panic!("the same request learns the winner");
        };
        assert_eq!(current_marker.entity_id.as_deref(), Some("ns-1"));
    }

    /// Memory storage that deletes one armed object just before the next
    /// `GET` of it, as a concurrent delete between a `HEAD` and the `GET`
    /// that follows it would.
    #[derive(Debug, Default)]
    struct VanishingBackend {
        inner: MemoryBackend,
        armed: std::sync::Mutex<Option<String>>,
    }

    impl VanishingBackend {
        fn vanish_before_next_get(&self, path: &str) {
            *self.armed.lock().expect("lock") = Some(path.to_string());
        }
    }

    #[async_trait]
    impl StorageBackend for VanishingBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            let armed = {
                let mut armed = self.armed.lock().expect("lock");
                if armed.as_deref() == Some(path) {
                    armed.take()
                } else {
                    None
                }
            };
            if armed.is_some() {
                self.inner.delete(path).await?;
            }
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
            self.inner.delete(path).await
        }

        async fn list(
            &self,
            prefix: &str,
        ) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn list_page(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            limit: usize,
        ) -> arco_core::Result<arco_core::storage::ListPage> {
            self.inner.list_page(prefix, start_after, limit).await
        }

        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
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

    /// ADR-045 P2a review round 7 (blocker 4): a marker deleted between the
    /// store's `HEAD` and its `GET` is a missing marker, so a version-matched
    /// finalize reports the conflict at the empty version, as the backend's
    /// own conditional write does, and never an internal error.
    #[tokio::test]
    async fn a_marker_deleted_between_head_and_get_is_a_conflict() {
        let backend = Arc::new(VanishingBackend::default());
        let store = IdempotencyStoreImpl::new(Arc::clone(&backend));
        let marker = CatalogIdempotencyMarker::new_in_progress(
            "01924a7c-8d9f-7000-8000-0000000000f8".into(),
            CatalogOperation::CreateNamespace,
            "rh".into(),
        );
        let ClaimResult::Success { version } = store.claim(&marker).await.expect("claim") else {
            panic!("claimed");
        };
        backend.vanish_before_next_get(&marker.path());
        let result = store
            .finalize(
                &marker
                    .clone()
                    .finalize_committed("ns-1".into(), "sales".into()),
                &version,
            )
            .await
            .expect("a conflict, not an error");
        let FinalizeResult::Conflict { current_version } = result else {
            panic!("conflict, got {result:?}");
        };
        assert_eq!(current_version, ObjectVersion::new(String::new()));
    }

    /// ADR-045 section 7.1: a bound marker never answers a retry that cannot
    /// show the same principal, and the answer is the plain conflict.
    #[tokio::test]
    async fn bound_markers_answer_unbound_retries_with_a_conflict() {
        let store = IdempotencyStoreImpl::scoped(scoped_storage("analytics"));
        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let mut marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateCatalog,
            "rh".to_string(),
        );
        let scope = arco_core::AuthorityScope::workspace("acme", "analytics").expect("scope");
        marker = marker.bind(
            PermittedBinding::new(
                arco_core::ReplayBinding::new(&scope, "alice", "create_catalog", "rh")
                    .expect("binding"),
                &crate::authz::formats::test_permit(&scope),
            )
            .expect("permitted"),
        );
        let ClaimResult::Success { version } = store.claim(&marker).await.expect("claim") else {
            panic!("expected success");
        };
        store
            .finalize(
                &marker.finalize_committed("cat-1".into(), "sales".into()),
                &version,
            )
            .await
            .expect("finalize");

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateCatalog,
            "rh",
            DEFAULT_STALE_TIMEOUT,
        )
        .await
        .expect("check");
        assert!(matches!(result, IdempotencyCheck::Conflict), "{result:?}");
    }

    #[tokio::test]
    async fn test_check_idempotency_conflict() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let key = "01924a7c-8d9f-7000-8000-000000000001";

        let marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateNamespace,
            "hash1".to_string(),
        );
        let result = store.claim(&marker).await.expect("claim");
        let ClaimResult::Success { version } = result else {
            panic!("expected success");
        };
        let finalized = marker.finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        store
            .finalize(&finalized, &version)
            .await
            .expect("finalize");

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateNamespace,
            "hash2",
            DEFAULT_STALE_TIMEOUT,
        )
        .await
        .expect("check");
        assert!(matches!(result, IdempotencyCheck::Conflict));
    }

    #[tokio::test]
    async fn test_check_idempotency_stale_takeover() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let hash = "test_hash";

        let mut marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateNamespace,
            hash.to_string(),
        );
        marker.started_at = Utc::now() - chrono::Duration::minutes(10);

        let result = store.claim(&marker).await.expect("claim");
        assert!(matches!(result, ClaimResult::Success { .. }));

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateNamespace,
            hash,
            chrono::Duration::minutes(5),
        )
        .await
        .expect("check");

        assert!(
            matches!(result, IdempotencyCheck::Proceed { .. }),
            "stale marker should allow takeover, got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_check_idempotency_in_progress_not_stale() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let hash = "test_hash";

        let marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateNamespace,
            hash.to_string(),
        );

        let result = store.claim(&marker).await.expect("claim");
        assert!(matches!(result, ClaimResult::Success { .. }));

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateNamespace,
            hash,
            chrono::Duration::minutes(5),
        )
        .await
        .expect("check");

        assert!(
            matches!(result, IdempotencyCheck::InProgress { .. }),
            "fresh in-progress marker should not allow takeover, got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_takeover_race_returns_replay_when_finalized() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let hash = "test_hash";

        let mut marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateNamespace,
            hash.to_string(),
        );
        marker.started_at = Utc::now() - chrono::Duration::minutes(10);

        let result = store.claim(&marker).await.expect("claim");
        let ClaimResult::Success { version } = result else {
            panic!("expected success");
        };

        let finalized = marker.finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        store
            .finalize(&finalized, &version)
            .await
            .expect("finalize");

        let result = check_idempotency(
            &store,
            Some(key),
            CatalogOperation::CreateNamespace,
            hash,
            chrono::Duration::minutes(5),
        )
        .await
        .expect("check");

        match result {
            IdempotencyCheck::Replay {
                entity_id,
                entity_name,
            } => {
                assert_eq!(entity_id, "ns_001");
                assert_eq!(entity_name, "my-namespace");
            }
            _ => {
                panic!("expected Replay after concurrent finalization, got {result:?}");
            }
        }
    }

    #[test]
    fn test_calculate_retry_after_bounds() {
        let stale_timeout = chrono::Duration::minutes(5);

        let fresh_start = Utc::now();
        let retry = calculate_retry_after(fresh_start, stale_timeout);
        assert!((1..=300).contains(&retry), "fresh marker retry={retry}");

        let old_start = Utc::now() - chrono::Duration::minutes(10);
        let retry = calculate_retry_after(old_start, stale_timeout);
        assert_eq!(retry, 1, "expired marker should return min bound");
    }

    #[test]
    fn test_calculate_retry_after_jitter_range() {
        let stale_timeout = chrono::Duration::seconds(100);
        let started_at = DateTime::parse_from_rfc3339("2025-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        let now_min_jitter = DateTime::parse_from_rfc3339("2025-01-01T00:00:00.000000000Z")
            .unwrap()
            .with_timezone(&Utc);
        let retry_min = calculate_retry_after_at(now_min_jitter, started_at, stale_timeout);
        assert_eq!(retry_min, 100, "0 nanos → factor 1.0 → 100s");

        let now_max_jitter = DateTime::parse_from_rfc3339("2025-01-01T00:00:00.999999999Z")
            .unwrap()
            .with_timezone(&Utc);
        let retry_max = calculate_retry_after_at(now_max_jitter, started_at, stale_timeout);
        assert!(
            (118..=120).contains(&retry_max),
            "999M nanos → factor ~1.2 → ~120s, got {retry_max}"
        );

        assert!(
            retry_max >= retry_min,
            "jitter must be non-negative: min={retry_min}, max={retry_max}"
        );
    }

    #[tokio::test]
    async fn test_takeover_cas_preserves_finalized_state() {
        let storage = Arc::new(MemoryBackend::new());
        let store = IdempotencyStoreImpl::new(storage);

        let key = "01924a7c-8d9f-7000-8000-000000000001";
        let hash = "test_hash";

        let mut marker = CatalogIdempotencyMarker::new_in_progress(
            key.to_string(),
            CatalogOperation::CreateNamespace,
            hash.to_string(),
        );
        marker.started_at = Utc::now() - chrono::Duration::minutes(10);

        let result = store.claim(&marker).await.expect("claim");
        let ClaimResult::Success { version } = result else {
            panic!("expected success");
        };

        let finalized = marker
            .clone()
            .finalize_committed("ns_001".to_string(), "my-namespace".to_string());
        store
            .finalize(&finalized, &version)
            .await
            .expect("finalize");

        let stale_version = ObjectVersion::new("stale_version");
        let takeover_result = store
            .takeover(&marker, &stale_version, DEFAULT_STALE_TIMEOUT)
            .await
            .expect("takeover");

        match takeover_result {
            TakeoverResult::RaceDetected { current_marker, .. } => {
                assert_eq!(current_marker.status, IdempotencyStatus::Committed);
                assert_eq!(current_marker.entity_id, Some("ns_001".to_string()));
            }
            TakeoverResult::Success { .. } | TakeoverResult::Conflict => {
                panic!("CAS should fail when marker was already finalized");
            }
        }
    }
}
