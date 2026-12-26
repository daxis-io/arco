//! Ledger slot-ownership protocol activation (ADR-045 section 5.2).
//!
//! The slot-ownership protocol starts in a scope only after every governance
//! writer and settling reader using legacy mode has drained, including their
//! in-flight storage writes. P3d owns the offline cutover tooling that will
//! take the operator's attestation and write the scope's
//! **protocol-activation record**. The default writer emits version 1. An
//! explicit admin opt-in can write version 2 at first activation to record
//! the drained legacy head for exact settlement.
//!
//! - **No record, or a retired one:** this binary keeps today's protocol in
//!   the scope (no reservation is ever deleted), and refuses new-protocol
//!   reservation and adoption with [`LEDGER_PROTOCOL_NOT_ACTIVE`].
//! - **An active record for this exact scope:** every governance write runs
//!   the slot-ownership protocol.
//!
//! # One record per deployment
//!
//! A record identifies its deployment by three fields: the operator-named
//! `deploymentId` of the release that the attested drain admitted, a
//! server-issued `activationId`, and a `generation` that starts at 1.
//!
//! - A whole-scope rollback retires the record ([`retire_ledger_protocol`])
//!   before an old binary serves the scope. A retired record never becomes
//!   active again: no code path rewrites a retired record into an active one
//!   except a new activation, which takes the next generation.
//! - Re-upgrading writes a **new** record ([`activate_ledger_protocol`]). Its
//!   drain must be attested after the retirement and must name a deployment
//!   other than the retired one. A record from an earlier deployment
//!   therefore never certifies a later drain.
//!
//! The record lives at [`LEDGER_PROTOCOL_ACTIVATION_PATH`], next to the
//! watermark markers that every reader of the ledger head already reads, so
//! activating the protocol needs no new read permission. Only the offline
//! cutover tooling writes it. The legacy admin writers require
//! `format-marker-admin` (or this crate's test configuration). The internal
//! registry lifecycle in `arco-api` owns version 3 publication.

use serde::{Deserialize, Serialize};

#[cfg(any(test, feature = "format-marker-admin"))]
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{AuthorityScope, BoundScope, ScopedStorage};

use crate::error::{CatalogError, Result};

#[cfg(any(test, feature = "format-marker-admin"))]
use super::{
    METASTORE_LEDGER_LATEST_WATERMARK, METASTORE_LEDGER_PENDING_WATERMARK, METASTORE_LEDGER_PREFIX,
    METASTORE_LEDGER_SEQUENCE_PREFIX, MetastoreLedger, MetastoreLedgerWatermark,
};
#[cfg(any(test, feature = "format-marker-admin"))]
use crate::metastore::slot_intent::METASTORE_SLOT_INTENT_PREFIX;

/// Scope-relative path of the protocol-activation record.
pub const LEDGER_PROTOCOL_ACTIVATION_PATH: &str =
    "ledger/metastore-latest/protocol-activation.json";

/// The default persisted activation version.
pub const LEDGER_PROTOCOL_ACTIVATION_VERSION: u32 = 1;

const LEDGER_PROTOCOL_LEGACY_BOUNDARY_VERSION: u32 = 2;
const LEDGER_PROTOCOL_HELD_ACTIVATION_VERSION: u32 = 3;

/// Refusal of a new-protocol reservation or adoption in a scope without an
/// active protocol-activation record (the mixed-writer rejection).
pub const LEDGER_PROTOCOL_NOT_ACTIVE: &str = "ledger_protocol_not_active";

/// Upper bound on an activation record, so a corrupt object is never read
/// unbounded.
pub const MAX_ACTIVATION_BYTES: usize = 16 * 1024;

/// The operator's attestation that every governance writer predating the
/// slot-ownership protocol has drained from the scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LedgerDrainAttestation {
    /// The operator or automation identity that attested.
    pub attested_by: String,
    /// The release deployment the drain admits: the only writers left
    /// serving the scope belong to it.
    pub deployment_id: String,
    /// What was drained and how the drain was verified.
    pub statement: String,
    /// When the drain was attested (milliseconds since the epoch).
    pub attested_at_ms: i64,
}

impl LedgerDrainAttestation {
    fn validate(&self) -> Result<()> {
        let blank = |value: &str| value.trim().is_empty();
        if blank(&self.attested_by) || blank(&self.deployment_id) || blank(&self.statement) {
            return Err(CatalogError::Validation {
                message: "a ledger drain attestation needs its attester, deployment and statement"
                    .into(),
            });
        }
        Ok(())
    }
}

/// Whether an activation record is in force.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LedgerProtocolState {
    /// The slot-ownership protocol is in force in the scope.
    Active,
    /// A whole-scope rollback retired the record. It never becomes active
    /// again.
    Retired {
        /// The operator or automation identity that retired it.
        #[serde(rename = "retiredBy")]
        retired_by: String,
        /// Why it was retired.
        reason: String,
        /// When it was retired (milliseconds since the epoch).
        #[serde(rename = "retiredAtMs")]
        retired_at_ms: i64,
    },
}

/// The settled legacy head recorded by the first activation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LedgerLegacyBoundary {
    /// The ledger had no settled head.
    Empty,
    /// The ledger had a settled head at this slot and event.
    Settled {
        /// The last legacy slot.
        sequence: u64,
        /// The event named by the settled watermark.
        #[serde(rename = "eventId")]
        event_id: String,
    },
}

impl LedgerLegacyBoundary {
    pub(super) const fn sequence(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Settled { sequence, .. } => *sequence,
        }
    }

    fn validate(&self) -> Result<()> {
        if let Self::Settled { sequence, event_id } = self
            && (*sequence == 0 || event_id.is_empty())
        {
            return Err(CatalogError::InvariantViolation {
                message: "ledger_protocol_activation_invalid: invalid settled legacy head".into(),
            });
        }
        Ok(())
    }
}

/// Provenance of a registry-held activation, persisted with the activation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LedgerActivationHold {
    /// Immutable offline request UUID.
    pub activation_attempt_id: uuid::Uuid,
    /// SHA-256 of the complete canonical v4 registry hold.
    pub hold_sha256: String,
    /// Exact GCS generation at which that hold was observed.
    pub held_registry_generation: String,
}

impl LedgerActivationHold {
    fn is_valid(&self) -> bool {
        !self.activation_attempt_id.is_nil()
            && self.hold_sha256.len() == 64
            && self
                .hold_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            && matches!(self.held_registry_generation.as_bytes(), [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit))
    }
}

/// The persisted protocol-activation record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LedgerProtocolActivationV1 {
    /// The wire version, 1 by default, 2 with a legacy boundary, or 3 with a hold.
    pub version: u32,
    /// Server-issued activation ID.
    pub activation_id: String,
    /// 1 for the scope's first activation, then one more for each
    /// re-activation after a rollback.
    pub generation: u64,
    /// The exact scope the record activates.
    pub scope: BoundScope,
    /// The deployment the attested drain admitted.
    pub deployment_id: String,
    /// The attested drain.
    pub drain: LedgerDrainAttestation,
    /// The activation this one follows, after that one's retirement.
    pub supersedes: Option<String>,
    /// When the record was written (milliseconds since the epoch).
    pub activated_at_ms: i64,
    /// Whether the record is in force.
    pub state: LedgerProtocolState,
    /// Present only on a version 2 first activation, including after retirement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_boundary: Option<LedgerLegacyBoundary>,
    /// Present only on version 3, including after retirement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation_hold: Option<LedgerActivationHold>,
}

impl LedgerProtocolActivationV1 {
    /// Builds the first activation record for `scope`.
    ///
    /// # Errors
    ///
    /// Returns a validation error for the tenant identity root or an
    /// incomplete attestation.
    pub fn first(scope: &AuthorityScope, drain: LedgerDrainAttestation) -> Result<Self> {
        drain.validate()?;
        Ok(Self {
            version: LEDGER_PROTOCOL_ACTIVATION_VERSION,
            activation_id: ulid::Ulid::new().to_string(),
            generation: 1,
            scope: BoundScope::from_authority_scope(scope)?,
            deployment_id: drain.deployment_id.clone(),
            drain,
            supersedes: None,
            activated_at_ms: chrono::Utc::now().timestamp_millis(),
            state: LedgerProtocolState::Active,
            legacy_boundary: None,
            activation_hold: None,
        })
    }

    /// Builds the record that re-activates the protocol after `retired`.
    ///
    /// # Errors
    ///
    /// Returns a precondition error unless `retired` is retired, the drain
    /// was attested after that retirement, and it names another deployment:
    /// a record from an earlier deployment never certifies a later drain.
    pub fn after(retired: &Self, drain: LedgerDrainAttestation) -> Result<Self> {
        drain.validate()?;
        let LedgerProtocolState::Retired { retired_at_ms, .. } = &retired.state else {
            return Err(CatalogError::PreconditionFailed {
                message: "ledger_protocol_already_active".into(),
            });
        };
        if drain.deployment_id == retired.deployment_id {
            return Err(CatalogError::PreconditionFailed {
                message: "ledger_protocol_drain_stale: the drain names the retired deployment"
                    .into(),
            });
        }
        if drain.attested_at_ms <= *retired_at_ms {
            return Err(CatalogError::PreconditionFailed {
                message: "ledger_protocol_drain_stale: the drain predates the rollback".into(),
            });
        }
        let generation =
            retired
                .generation
                .checked_add(1)
                .ok_or_else(|| CatalogError::InvariantViolation {
                    message: "ledger protocol generation exhausted".into(),
                })?;
        Ok(Self {
            version: LEDGER_PROTOCOL_ACTIVATION_VERSION,
            activation_id: ulid::Ulid::new().to_string(),
            generation,
            scope: retired.scope.clone(),
            deployment_id: drain.deployment_id.clone(),
            drain,
            supersedes: Some(retired.activation_id.clone()),
            activated_at_ms: chrono::Utc::now().timestamp_millis(),
            state: LedgerProtocolState::Active,
            legacy_boundary: None,
            activation_hold: None,
        })
    }

    /// Whether the record is in force.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self.state, LedgerProtocolState::Active)
    }

    /// Decodes and validates a record read from `scope`'s storage.
    ///
    /// # Errors
    ///
    /// Returns an invariant violation when the bytes are not a supported
    /// activation record for exactly `scope`.
    pub fn decode(bytes: &[u8], scope: &AuthorityScope) -> Result<Self> {
        let invalid = |message: String| CatalogError::InvariantViolation {
            message: format!("ledger_protocol_activation_invalid: {message}"),
        };
        let record: Self = serde_json::from_slice(bytes).map_err(|err| invalid(err.to_string()))?;
        match (
            record.version,
            &record.legacy_boundary,
            &record.activation_hold,
        ) {
            (LEDGER_PROTOCOL_ACTIVATION_VERSION, None, None) => {}
            (LEDGER_PROTOCOL_LEGACY_BOUNDARY_VERSION, Some(boundary), None)
                if record.generation == 1 =>
            {
                boundary.validate()?;
            }
            (LEDGER_PROTOCOL_HELD_ACTIVATION_VERSION, None, Some(hold)) if hold.is_valid() => {}
            (
                LEDGER_PROTOCOL_ACTIVATION_VERSION
                | LEDGER_PROTOCOL_LEGACY_BOUNDARY_VERSION
                | LEDGER_PROTOCOL_HELD_ACTIVATION_VERSION,
                _,
                _,
            ) => {
                return Err(invalid(
                    "inconsistent version, legacy boundary or hold".into(),
                ));
            }
            (version, _, _) => return Err(invalid(format!("unsupported version {version}"))),
        }
        if record.activation_id.parse::<ulid::Ulid>().is_err()
            || record.generation == 0
            || record.deployment_id != record.drain.deployment_id
            || record.drain.validate().is_err()
            || (record.generation == 1) != record.supersedes.is_none()
        {
            return Err(invalid("inconsistent identity or attestation".into()));
        }
        if !record.scope.is(scope) {
            return Err(invalid("scope mismatch".into()));
        }
        Ok(record)
    }

    /// Builds a fresh, explicitly versioned activation for a verified registry hold.
    /// The caller must condition publication on the exact predecessor and separately
    /// verify that the hold and drain are current.
    ///
    /// # Errors
    /// Returns an error for invalid provenance, scope or drain, or an ineligible predecessor.
    pub fn for_hold(
        scope: &AuthorityScope,
        retired: Option<&Self>,
        drain: LedgerDrainAttestation,
        hold: LedgerActivationHold,
    ) -> Result<Self> {
        if !hold.is_valid() || retired.is_some_and(|record| !record.scope.is(scope)) {
            return Err(CatalogError::Validation {
                message: "invalid ledger activation hold provenance or predecessor scope".into(),
            });
        }
        let mut record = match retired {
            Some(retired) => Self::after(retired, drain)?,
            None => Self::first(scope, drain)?,
        };
        record.version = LEDGER_PROTOCOL_HELD_ACTIVATION_VERSION;
        record.activation_hold = Some(hold);
        Ok(record)
    }

    /// Encodes the persisted activation record.
    ///
    /// # Errors
    /// Returns an error if serialization fails.
    pub fn encode(&self) -> Result<bytes::Bytes> {
        serde_json::to_vec_pretty(self)
            .map(bytes::Bytes::from)
            .map_err(|err| CatalogError::Serialization {
                message: format!("failed to encode ledger protocol activation: {err}"),
            })
    }
}

/// The scope's activation record and its storage version.
#[derive(Debug, Clone)]
struct StoredActivation {
    record: LedgerProtocolActivationV1,
    #[cfg_attr(not(any(test, feature = "format-marker-admin")), allow(dead_code))]
    version: String,
}

async fn read_activation(storage: &ScopedStorage) -> Result<Option<StoredActivation>> {
    let Some(meta) = storage
        .head_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .await
        .map_err(CatalogError::from)?
    else {
        return Ok(None);
    };
    if meta.size == 0 || meta.size > MAX_ACTIVATION_BYTES as u64 {
        return Err(CatalogError::InvariantViolation {
            message: format!(
                "ledger_protocol_activation_invalid: size {} is outside 1..={MAX_ACTIVATION_BYTES}",
                meta.size
            ),
        });
    }
    let bytes = storage
        .get_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)
        .await
        .map_err(CatalogError::from)?;
    let record = LedgerProtocolActivationV1::decode(&bytes, storage.scope())?;
    Ok(Some(StoredActivation {
        record,
        version: meta.version,
    }))
}

/// Reads the scope's protocol-activation record, active or retired.
///
/// A record that cannot be read is never treated as absent: a storage error
/// is returned, and an invalid record or one for another scope fails closed.
///
/// # Errors
///
/// Returns a storage error or an invariant violation.
pub async fn load_ledger_protocol(
    storage: &ScopedStorage,
) -> Result<Option<LedgerProtocolActivationV1>> {
    Ok(read_activation(storage).await?.map(|stored| stored.record))
}

/// Returns the scope's **active** activation record, if any.
///
/// # Errors
///
/// Returns the errors of [`load_ledger_protocol`].
pub async fn active_ledger_protocol(
    storage: &ScopedStorage,
) -> Result<Option<LedgerProtocolActivationV1>> {
    Ok(load_ledger_protocol(storage)
        .await?
        .filter(LedgerProtocolActivationV1::is_active))
}

/// The refusal of a new-protocol reservation or adoption in a scope without
/// an active activation record.
#[must_use]
pub fn ledger_protocol_not_active() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 409,
        message: LEDGER_PROTOCOL_NOT_ACTIVE.to_string(),
    }
}

/// Requires the scope's active activation record.
///
/// # Errors
///
/// Returns [`LEDGER_PROTOCOL_NOT_ACTIVE`] without an active record, and the
/// errors of [`load_ledger_protocol`].
pub async fn require_ledger_protocol(
    storage: &ScopedStorage,
) -> Result<LedgerProtocolActivationV1> {
    active_ledger_protocol(storage)
        .await?
        .ok_or_else(ledger_protocol_not_active)
}

/// Writes the scope's activation record after an attested drain.
///
/// This admin-only API is for the P3d cutover command. P3a ships no
/// activation command. An unresolved slot may survive the drain (ADR §5.5).
///
/// - With no record, it writes generation 1 with `DoesNotExist`.
/// - Over a retired record, it writes the next generation by version match,
///   only for a drain attested after the retirement that names another
///   deployment.
/// - Over an active record, it returns that record when the drain is the one
///   it records (a retry after a lost response), and refuses otherwise.
///
/// # Errors
///
/// Returns a validation error for an incomplete attestation, a precondition
/// error for a stale drain or an active record with another drain, and a
/// storage error when the write fails.
#[cfg(any(test, feature = "format-marker-admin"))]
pub async fn activate_ledger_protocol(
    storage: &ScopedStorage,
    drain: LedgerDrainAttestation,
) -> Result<LedgerProtocolActivationV1> {
    activate_ledger_protocol_inner(storage, drain, false).await
}

/// Activates the protocol and, on the first activation only, records the
/// settled legacy head in the same conditional write.
///
/// The attested drain must cover writers, settling readers, repair and their
/// in-flight writes through activation. Every activation-aware reader,
/// including readers of bootstrap recovery receipts, must support version 2.
/// A same-drain retry returns the stored record, including version 1.
/// Reactivation writes version 1 and requires all-owned exact proof, which
/// can fail on a prefix containing intent-less legacy slots.
///
/// # Errors
///
/// Also returns an error if the first activation cannot read a clean ledger head.
#[cfg(any(test, feature = "format-marker-admin"))]
pub async fn activate_ledger_protocol_with_legacy_boundary(
    storage: &ScopedStorage,
    drain: LedgerDrainAttestation,
) -> Result<LedgerProtocolActivationV1> {
    activate_ledger_protocol_inner(storage, drain, true).await
}

#[cfg(any(test, feature = "format-marker-admin"))]
async fn activate_ledger_protocol_inner(
    storage: &ScopedStorage,
    drain: LedgerDrainAttestation,
    capture_legacy_boundary: bool,
) -> Result<LedgerProtocolActivationV1> {
    let current = read_activation(storage).await?;
    let (record, precondition) = match current {
        None => {
            let mut record = LedgerProtocolActivationV1::first(storage.scope(), drain.clone())?;
            if capture_legacy_boundary {
                let head = MetastoreLedger::new(storage.clone())?
                    .migration_head()
                    .await?;
                let boundary = head.watermark.map_or(LedgerLegacyBoundary::Empty, |head| {
                    LedgerLegacyBoundary::Settled {
                        sequence: head.sequence,
                        event_id: head.event_id,
                    }
                });
                boundary.validate()?;
                record.version = LEDGER_PROTOCOL_LEGACY_BOUNDARY_VERSION;
                record.legacy_boundary = Some(boundary);
            }
            (record, WritePrecondition::DoesNotExist)
        }
        Some(stored) if stored.record.is_active() => {
            return if stored.record.activation_hold.is_none() && stored.record.drain == drain {
                Ok(stored.record)
            } else {
                Err(CatalogError::PreconditionFailed {
                    message: "ledger_protocol_already_active".into(),
                })
            };
        }
        Some(stored) => (
            LedgerProtocolActivationV1::after(&stored.record, drain.clone())?,
            WritePrecondition::MatchesVersion(stored.version),
        ),
    };
    match storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            record.encode()?,
            precondition,
        )
        .await?
    {
        WriteResult::Success { .. } => Ok(record),
        WriteResult::PreconditionFailed { .. } => match read_activation(storage).await? {
            Some(stored)
                if stored.record.is_active()
                    && stored.record.activation_hold.is_none()
                    && stored.record.drain == drain =>
            {
                Ok(stored.record)
            }
            _ => Err(CatalogError::PreconditionFailed {
                message: "ledger protocol activation changed concurrently".into(),
            }),
        },
    }
}

/// Retires the named deployment activation during a whole-scope rollback.
///
/// The P3d offline cutover owner must drain writers, settling readers and repair,
/// reconcile outstanding intents and verify pre-marker rollback eligibility
/// before retirement. The read-only settled-slot check requires that drain
/// to remain in force through the activation write. The activation CAS only
/// protects its own key and does not fence ledger writes. P3a ships no
/// retirement command. A nonempty ledger requires a durable latest watermark
/// because historical sequence listings cannot certify a settled cut.
/// A retry for the same retired activation returns its record.
///
/// # Errors
///
/// Returns an error when the activation is absent, changed or registry-held, the next
/// slot is not free, the watermarks do not establish a settled head, or a
/// storage operation fails.
#[cfg(any(test, feature = "format-marker-admin"))]
pub async fn retire_ledger_protocol(
    storage: &ScopedStorage,
    expected_activation_id: &str,
    retired_by: &str,
    reason: &str,
) -> Result<LedgerProtocolActivationV1> {
    if retired_by.trim().is_empty() || reason.trim().is_empty() {
        return Err(CatalogError::Validation {
            message: "retiring a ledger protocol activation needs its operator and reason".into(),
        });
    }
    let Some(stored) = read_activation(storage).await? else {
        return Err(CatalogError::PreconditionFailed {
            message: LEDGER_PROTOCOL_NOT_ACTIVE.into(),
        });
    };
    // The legacy writer has no registry fence and could otherwise race release.
    if stored.record.activation_hold.is_some() {
        return Err(CatalogError::PreconditionFailed {
            message: "ledger_protocol_held_activation_requires_coordinated_retirement".into(),
        });
    }
    if stored.record.activation_id != expected_activation_id {
        return Err(CatalogError::PreconditionFailed {
            message: "ledger protocol activation changed before retirement".into(),
        });
    }
    if !stored.record.is_active() {
        return Ok(stored.record);
    }
    require_settled_retirement_slot(storage, stored.record.legacy_boundary.as_ref()).await?;

    let mut retired = stored.record.clone();
    retired.state = LedgerProtocolState::Retired {
        retired_by: retired_by.to_string(),
        reason: reason.to_string(),
        retired_at_ms: chrono::Utc::now()
            .timestamp_millis()
            .max(stored.record.drain.attested_at_ms.saturating_add(1)),
    };
    match storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            retired.encode()?,
            WritePrecondition::MatchesVersion(stored.version),
        )
        .await?
    {
        WriteResult::Success { .. } => Ok(retired),
        WriteResult::PreconditionFailed { .. } => match read_activation(storage).await? {
            Some(current)
                if !current.record.is_active()
                    && current.record.activation_id == retired.activation_id =>
            {
                Ok(current.record)
            }
            _ => Err(CatalogError::PreconditionFailed {
                message: "ledger protocol activation changed concurrently".into(),
            }),
        },
    }
}

#[cfg(any(test, feature = "format-marker-admin"))]
async fn require_settled_retirement_slot(
    storage: &ScopedStorage,
    legacy_boundary: Option<&LedgerLegacyBoundary>,
) -> Result<()> {
    let ledger = MetastoreLedger::new(storage.clone())?;
    let latest = read_retirement_watermark(storage, METASTORE_LEDGER_LATEST_WATERMARK).await?;
    if let Some(LedgerLegacyBoundary::Settled { sequence, event_id }) = legacy_boundary
        && latest.as_ref().is_none_or(|watermark| {
            watermark.sequence < *sequence
                || (watermark.sequence == *sequence && &watermark.event_id != event_id)
        })
    {
        return Err(CatalogError::PreconditionFailed {
            message: "ledger protocol retirement requires a latest watermark covering the legacy boundary"
                .into(),
        });
    }
    let head = latest.as_ref().map_or(0, |watermark| watermark.sequence);
    let next = head
        .checked_add(1)
        .ok_or_else(|| CatalogError::PreconditionFailed {
            message: "ledger protocol retirement cannot check the next slot: sequence exhausted"
                .into(),
        })?;
    let pending = read_retirement_watermark(storage, METASTORE_LEDGER_PENDING_WATERMARK).await?;
    if pending.is_some_and(|pending| {
        pending.sequence == 0
            || pending.event_id.is_empty()
            || pending.sequence > head
            || (pending.sequence == head && latest.as_ref() != Some(&pending))
    }) {
        return Err(CatalogError::PreconditionFailed {
            message: "ledger protocol retirement requires a settled pending watermark".into(),
        });
    }
    let markerless = latest.is_none();
    if let Some(latest) = latest {
        if latest.sequence == 0 || latest.event_id.is_empty() {
            return Err(CatalogError::PreconditionFailed {
                message: "ledger protocol retirement requires a valid latest watermark".into(),
            });
        }
        let _ = ledger.verified_latest_watermark(latest).await?;
    }
    let occupied = ledger.read_reservation(next).await?.is_some()
        || !matches!(ledger.read_intent(next).await?, Ok(None));
    if markerless {
        // LIST can expose unexpected history, but cannot certify a nonempty cut.
        if occupied
            || !storage
                .list(METASTORE_LEDGER_SEQUENCE_PREFIX)
                .await?
                .is_empty()
            || !storage.list(METASTORE_LEDGER_PREFIX).await?.is_empty()
            || !storage.list(METASTORE_SLOT_INTENT_PREFIX).await?.is_empty()
        {
            return Err(CatalogError::PreconditionFailed {
                message: "ledger protocol retirement requires a durable latest watermark for a nonempty ledger".into(),
            });
        }
    } else if occupied {
        return Err(CatalogError::PreconditionFailed {
            message: format!("ledger protocol retirement requires slot {next} to be free"),
        });
    }
    Ok(())
}

#[cfg(any(test, feature = "format-marker-admin"))]
async fn read_retirement_watermark(
    storage: &ScopedStorage,
    path: &str,
) -> Result<Option<MetastoreLedgerWatermark>> {
    if storage.head_raw(path).await?.is_none() {
        return Ok(None);
    }
    // A marker that HEAD found but GET could not read is not absent.
    let bytes = storage.get_raw(path).await?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|err| CatalogError::Serialization {
            message: format!("failed to deserialize metastore watermark marker: {err}"),
        })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arco_core::storage::{MemoryBackend, WritePrecondition};

    use super::*;

    // Frozen activation reader fields and serde policy from 692abc2a.
    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    #[allow(dead_code)]
    struct PinnedActivationReader {
        version: u32,
        activation_id: String,
        generation: u64,
        scope: BoundScope,
        deployment_id: String,
        drain: LedgerDrainAttestation,
        supersedes: Option<String>,
        activated_at_ms: i64,
        state: LedgerProtocolState,
    }

    #[tokio::test]
    async fn legacy_boundary_wire_version_is_explicit_and_default_off() {
        let storage_v1 = storage();
        let storage_v2 = storage();
        let drain = drain("release-1/a", 10);
        let v1 = activate_ledger_protocol(&storage_v1, drain.clone())
            .await
            .unwrap();
        let v2 = activate_ledger_protocol_with_legacy_boundary(&storage_v2, drain)
            .await
            .unwrap();
        let v1_bytes = storage_v1
            .get_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)
            .await
            .unwrap();
        let v2_bytes = storage_v2
            .get_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<PinnedActivationReader>(&v1_bytes)
                .unwrap()
                .version,
            1
        );
        let error = serde_json::from_slice::<PinnedActivationReader>(&v2_bytes).unwrap_err();
        assert!(
            error.to_string().contains("unknown field `legacyBoundary`"),
            "{error}"
        );
        assert_eq!(v1.legacy_boundary, None);
        assert_eq!(v2.legacy_boundary, Some(LedgerLegacyBoundary::Empty));
        for (record, bytes) in [(&v1, &v1_bytes), (&v2, &v2_bytes)] {
            let wire: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            assert!(wire.get("activationHold").is_none());
            let decoded = LedgerProtocolActivationV1::decode(bytes, storage_v1.scope()).unwrap();
            assert_eq!(&decoded, record);
            assert_eq!(&decoded.encode().unwrap(), bytes);
        }

        let raw: serde_json::Value = serde_json::from_slice(&v2_bytes).unwrap();
        for bad in [
            serde_json::json!({"version": 1}),
            serde_json::json!({"legacyBoundary": null}),
            serde_json::json!({"legacyBoundary": {"kind": "settled", "sequence": 0, "eventId": "event"}}),
            serde_json::json!({"generation": 2, "supersedes": v1.activation_id}),
        ] {
            let mut record = raw.clone();
            record
                .as_object_mut()
                .unwrap()
                .extend(bad.as_object().unwrap().clone());
            assert!(
                LedgerProtocolActivationV1::decode(
                    &serde_json::to_vec(&record).unwrap(),
                    storage_v2.scope()
                )
                .is_err()
            );
        }
    }

    #[test]
    fn held_activation_wire_requires_exact_version_three_provenance() {
        use serde_json::{Value, json};

        let storage = storage();
        let provenance = LedgerActivationHold {
            activation_attempt_id: uuid::Uuid::new_v4(),
            hold_sha256: "a".repeat(64),
            held_registry_generation: "9223372036854775807".into(),
        };
        let record = LedgerProtocolActivationV1::for_hold(
            storage.scope(),
            None,
            drain("release-1/a", 10),
            provenance.clone(),
        )
        .unwrap();
        let bytes = record.encode().unwrap();
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire["version"], json!(3));
        assert_eq!(
            wire["activationHold"],
            json!({
                "activationAttemptId": provenance.activation_attempt_id,
                "holdSha256": provenance.hold_sha256,
                "heldRegistryGeneration": provenance.held_registry_generation,
            })
        );
        assert!(wire.get("legacyBoundary").is_none());
        assert_eq!(
            LedgerProtocolActivationV1::decode(&bytes, storage.scope()).unwrap(),
            record
        );
        let older = serde_json::from_slice::<PinnedActivationReader>(&bytes).unwrap_err();
        assert!(older.to_string().contains("unknown field `activationHold`"));

        for invalid in [
            json!({"version": 1}),
            json!({"version": 2, "legacyBoundary": {"kind": "empty"}}),
            json!({"legacyBoundary": {"kind": "empty"}}),
            json!({"activationHold": null}),
            json!({"activationHold": []}),
        ] {
            let mut crossed = wire.clone();
            crossed
                .as_object_mut()
                .unwrap()
                .extend(invalid.as_object().unwrap().clone());
            let bytes = serde_json::to_vec(&crossed).unwrap();
            assert!(LedgerProtocolActivationV1::decode(&bytes, storage.scope()).is_err());
        }
        for (field, invalid) in [
            ("activationAttemptId", json!(uuid::Uuid::nil())),
            ("holdSha256", json!("A".repeat(64))),
            ("holdSha256", json!("a".repeat(63))),
            ("heldRegistryGeneration", json!("01")),
            ("heldRegistryGeneration", json!(42)),
            ("unknown", json!(true)),
        ] {
            let mut malformed = wire.clone();
            malformed["activationHold"][field] = invalid;
            let bytes = serde_json::to_vec(&malformed).unwrap();
            assert!(
                LedgerProtocolActivationV1::decode(&bytes, storage.scope()).is_err(),
                "{field}"
            );
        }
    }

    fn storage() -> ScopedStorage {
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics").expect("storage")
    }

    fn drain(deployment: &str, at: i64) -> LedgerDrainAttestation {
        LedgerDrainAttestation {
            attested_by: "operator".into(),
            deployment_id: deployment.into(),
            statement: "every pre-release-1 governance writer stopped".into(),
            attested_at_ms: at,
        }
    }

    #[tokio::test]
    async fn activation_round_trips_and_is_idempotent_for_the_same_drain() {
        let storage = storage();
        assert!(active_ledger_protocol(&storage).await.unwrap().is_none());
        let error = require_ledger_protocol(&storage).await.unwrap_err();
        assert!(
            error.to_string().contains(LEDGER_PROTOCOL_NOT_ACTIVE),
            "{error}"
        );

        let record = activate_ledger_protocol(&storage, drain("release-1/a", 10))
            .await
            .unwrap();
        assert_eq!(record.generation, 1);
        assert!(record.supersedes.is_none());
        assert_eq!(require_ledger_protocol(&storage).await.unwrap(), record);
        // A retry after a lost response gets the record it wrote.
        assert_eq!(
            activate_ledger_protocol(&storage, drain("release-1/a", 10))
                .await
                .unwrap(),
            record
        );
        // Another drain never replaces an active record.
        let error = activate_ledger_protocol(&storage, drain("release-1/b", 11))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("already_active"), "{error}");
    }

    /// ADR-045 P3 acceptance 6c: after a whole-scope rollback the old record
    /// certifies nothing, and re-upgrading needs a fresh drain and a new
    /// record.
    #[tokio::test]
    async fn a_rollback_retires_the_record_and_re_upgrading_needs_a_fresh_drain() {
        let storage = storage();
        let first = activate_ledger_protocol(&storage, drain("release-1/a", 10))
            .await
            .unwrap();
        let retired = retire_ledger_protocol(
            &storage,
            &first.activation_id,
            "operator",
            "rollback to release 0",
        )
        .await
        .unwrap();
        assert!(!retired.is_active());
        assert_eq!(retired.activation_id, first.activation_id);
        // Retiring again is a no-op.
        assert_eq!(
            retire_ledger_protocol(&storage, &first.activation_id, "operator", "again")
                .await
                .unwrap(),
            retired
        );
        // The retired record activates nothing.
        assert!(active_ledger_protocol(&storage).await.unwrap().is_none());
        assert!(
            require_ledger_protocol(&storage)
                .await
                .unwrap_err()
                .to_string()
                .contains(LEDGER_PROTOCOL_NOT_ACTIVE)
        );

        // The earlier deployment's drain cannot certify the re-upgrade, nor
        // can any drain attested before the rollback.
        let stale = activate_ledger_protocol(&storage, first.drain.clone())
            .await
            .unwrap_err();
        assert!(stale.to_string().contains("drain_stale"), "{stale}");
        let LedgerProtocolState::Retired { retired_at_ms, .. } = retired.state else {
            unreachable!()
        };
        let before_rollback = activate_ledger_protocol(
            &storage,
            drain("release-1/b", retired_at_ms.saturating_sub(1)),
        )
        .await
        .unwrap_err();
        assert!(
            before_rollback.to_string().contains("drain_stale"),
            "{before_rollback}"
        );
        assert!(active_ledger_protocol(&storage).await.unwrap().is_none());

        // A fresh drain for the new deployment writes a new record.
        let second = activate_ledger_protocol(&storage, drain("release-1/b", retired_at_ms + 1))
            .await
            .unwrap();
        assert_eq!(second.generation, 2);
        assert_eq!(
            second.supersedes.as_deref(),
            Some(first.activation_id.as_str())
        );
        assert_ne!(second.activation_id, first.activation_id);
        assert!(
            retire_ledger_protocol(
                &storage,
                &first.activation_id,
                "operator",
                "delayed rollback"
            )
            .await
            .is_err()
        );
        assert_eq!(require_ledger_protocol(&storage).await.unwrap(), second);
    }

    #[tokio::test]
    async fn invalid_or_foreign_records_fail_closed() {
        let storage = storage();
        let record = activate_ledger_protocol(&storage, drain("release-1/a", 10))
            .await
            .unwrap();
        let bytes = storage
            .get_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)
            .await
            .unwrap();
        let other = AuthorityScope::workspace("acme", "other").unwrap();
        assert!(LedgerProtocolActivationV1::decode(&bytes, &other).is_err());

        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        value["generation"] = 0.into();
        assert!(
            LedgerProtocolActivationV1::decode(
                &serde_json::to_vec(&value).unwrap(),
                storage.scope()
            )
            .is_err()
        );
        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        value["unknown"] = true.into();
        assert!(
            LedgerProtocolActivationV1::decode(
                &serde_json::to_vec(&value).unwrap(),
                storage.scope()
            )
            .is_err()
        );
        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        value["deploymentId"] = "release-1/other".into();
        assert!(
            LedgerProtocolActivationV1::decode(
                &serde_json::to_vec(&value).unwrap(),
                storage.scope()
            )
            .is_err()
        );
        assert_eq!(
            LedgerProtocolActivationV1::decode(&bytes, storage.scope()).unwrap(),
            record
        );

        storage
            .put_raw(
                LEDGER_PROTOCOL_ACTIVATION_PATH,
                bytes::Bytes::from_static(b"{"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(active_ledger_protocol(&storage).await.is_err());
    }
}
