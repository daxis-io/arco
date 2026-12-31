//! Version 1 inline records for the indexed tenant identity authority.
//!
//! The wire format is the output of `encode`, including the leading version.
//! Reject other encodings on read, even when a JSON decoder would accept them.

use arco_core::AuthorityScope;
use arco_indexed_state::{Authority, RecordDigest};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::metastore::events::{LifecycleState, PrincipalKind};
use crate::{CatalogError, Result};

/// Key of the tenant administrator set.
pub const ADMINISTRATORS: &str = "administrators";

/// Key of a validated stable principal ID.
#[must_use]
pub fn principal_key(id: &str) -> String {
    format!("principal/{id}")
}

/// Key of a validated issuer, claim and subject digest.
#[must_use]
pub fn subject_key(digest: &str) -> String {
    format!("subject/{digest}")
}

/// Key of a validated metastore ID.
#[must_use]
pub fn metastore_key(id: &str) -> String {
    format!("metastore/{id}")
}

/// Key in revision and command order, including the first (zero) command.
#[must_use]
pub fn change_key(revision: u64, command: u8) -> String {
    format!("change/{revision:020}/{command:03}")
}

/// A stable principal and its immutable sign-in reservation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Principal {
    /// Tenant-local principal ID.
    pub id: String,
    /// User, service principal or workload.
    pub kind: PrincipalKind,
    /// Active or disabled.
    pub status: LifecycleState,
    /// Digest of the reservation.
    pub subject: String,
}

/// An immutable reservation of one verified credential binding.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Subject {
    /// Trusted issuer.
    pub issuer: String,
    /// Name of the configured principal claim.
    pub claim: String,
    /// Exact verified value of the claim.
    pub subject: String,
    /// Stable ID of the principal owning this reservation.
    pub principal: String,
}

/// Tenant administrators. Metastore administrators are tracked separately.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Administrators {
    /// One to eight distinct principal IDs.
    pub principals: Vec<String>,
}

/// Permanent registration of one metastore allocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metastore {
    /// Tenant-local metastore ID.
    pub id: String,
    /// Operation that allocated this metastore.
    pub operation_id: Uuid,
}

/// Change requiring durable, per-metastore follow-up.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    /// Disable a principal.
    Disable,
}

/// Progress toward applying an identity change across all metastores.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeState {
    /// The change is visible at the tenant root and the walk is incomplete.
    Pending,
    /// Every registered metastore at selection has confirmed its barrier.
    Complete,
}

/// Work selected atomically with the principal mutation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    /// Operation requiring completion.
    pub change: ChangeKind,
    /// Affected principal ID.
    pub principal: String,
    /// Progress of the walk.
    pub state: ChangeState,
    /// Last metastore processed, or none before the walk starts.
    pub cursor: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Wire<T> {
    version: u8,
    #[serde(flatten)]
    record: T,
}

fn invalid() -> CatalogError {
    CatalogError::Validation {
        message: "invalid tenant identity record".into(),
    }
}

fn damaged() -> CatalogError {
    CatalogError::InvariantViolation {
        message: "invalid stored tenant identity record".into(),
    }
}

macro_rules! codec {
    ($record:ty, $max:literal) => {
        impl $record {
            /// Encode the validated, versioned JSON record.
            ///
            /// # Errors
            /// Rejects invalid fields or an encoding outside the row's byte limit.
            pub fn encode(&self) -> Result<Vec<u8>> {
                if !self.valid() {
                    return Err(invalid());
                }
                let bytes = serde_json::to_vec(&Wire {
                    version: 1,
                    record: self,
                })
                .map_err(|_| invalid())?;
                if bytes.len() > $max {
                    return Err(invalid());
                }
                Ok(bytes)
            }

            /// Read a bounded, canonical version 1 record.
            ///
            /// # Errors
            /// Rejects oversize, malformed, noncanonical or unsupported records.
            pub fn decode(bytes: &[u8]) -> Result<Self> {
                if bytes.len() > $max {
                    return Err(damaged());
                }
                let wire: Wire<Self> = serde_json::from_slice(bytes).map_err(|_| damaged())?;
                if wire.version != 1 || wire.record.encode().map_err(|_| damaged())? != bytes {
                    return Err(damaged());
                }
                Ok(wire.record)
            }
        }
    };
}

codec!(Principal, 216);
codec!(Subject, 1216);
codec!(Administrators, 564);
codec!(Metastore, 203);
codec!(Change, 270);

pub(super) fn valid_principal(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

pub(super) fn valid_metastore(id: &str) -> bool {
    id.len() <= 128 && AuthorityScope::metastore("tenant", id).is_ok()
}

impl Principal {
    fn valid(&self) -> bool {
        valid_principal(&self.id)
            && matches!(
                self.kind,
                PrincipalKind::User | PrincipalKind::ServicePrincipal | PrincipalKind::Workload
            )
            && matches!(
                self.status,
                LifecycleState::Active | LifecycleState::Disabled
            )
            && self.subject.len() == 64
            && self
                .subject
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}

// Account for escapes and UTF-8 in the JSON payload, excluding the quotes.
// Bound the input first so a rejected credential cannot force a large allocation.
fn fits(value: &str, limit: usize) -> bool {
    !value.is_empty()
        && value.len() <= limit
        && serde_json::to_vec(value).is_ok_and(|json| json.len() <= limit + 2)
}

pub(super) fn valid_provider(issuer: &str, claim: &str) -> bool {
    fits(issuer, 512) && fits(claim, 64)
}

pub(super) fn valid_binding(issuer: &str, claim: &str, subject: &str) -> bool {
    valid_provider(issuer, claim) && fits(subject, 512)
}

impl Subject {
    fn valid(&self) -> bool {
        valid_binding(&self.issuer, &self.claim, &self.subject) && valid_principal(&self.principal)
    }
}

/// Hash the exact UTF-8 strings in the authority's subject domain.
/// Each string is prefixed with its original byte count as a big-endian u32.
///
/// # Errors
/// Rejects empty strings or values exceeding the encoded field limits.
pub fn subject_digest(
    authority: &Authority,
    issuer: &str,
    claim: &str,
    subject: &str,
) -> Result<String> {
    if !valid_binding(issuer, claim, subject) {
        return Err(invalid());
    }
    let mut framed = Vec::with_capacity(12 + issuer.len() + claim.len() + subject.len());
    for value in [issuer, claim, subject] {
        let length = u32::try_from(value.len()).map_err(|_| invalid())?;
        framed.extend_from_slice(&length.to_be_bytes());
        framed.extend_from_slice(value.as_bytes());
    }
    Ok(authority.record_digest(RecordDigest::Subject, &framed))
}

impl Administrators {
    fn valid(&self) -> bool {
        (1..=8).contains(&self.principals.len())
            && self.principals.iter().all(|id| valid_principal(id))
            && self
                .principals
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == self.principals.len()
    }
}

impl Metastore {
    fn valid(&self) -> bool {
        valid_metastore(&self.id) && !self.operation_id.is_nil()
    }
}

impl Change {
    fn valid(&self) -> bool {
        valid_principal(&self.principal) && self.cursor.as_deref().is_none_or(valid_metastore)
    }
}

#[cfg(test)]
mod tests;
