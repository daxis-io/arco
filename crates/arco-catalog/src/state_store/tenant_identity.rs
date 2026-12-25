//! Current tenant identity for servers: one verified snapshot per tenant.
//!
//! A server keeps one [`TenantIdentityReader`] per tenant and shares it between
//! requests. Nothing calls it yet; admission and disclosure checks will.
//!
//! # Freshness
//!
//! [`TenantIdentityReader::read_after`] answers only from a head request that
//! started after the moment the caller names. There is no background refresh
//! and no age-based reuse. A caller that pinned a metastore HEAD passes a moment
//! taken after that pin. It then compares [`TenantIdentityCut::sequence`] with a
//! sequence it saw before the pin (ADR-049 section 8).
//!
//! # Bounds for one refresh
//!
//! | Case | Storage requests | Bytes at most |
//! | --- | --- | --- |
//! | Unchanged | 1: head | 64 KiB |
//! | First read or changed | 5: head, manifest, transaction, directory, block | 6.6 MiB |
//!
//! At most one refresh runs per reader. The reader keeps one snapshot, decoded
//! from an event log of at most [`MAX_IDENTITY_LOG_BYTES`], and a changed
//! refresh briefly holds a second one. A caller keeps its cut alive while it
//! holds it. The storage client owns timeouts and transport retries.
//!
//! # Failure
//!
//! Every failure is the same [`TenantIdentityUnavailable`], and nothing is
//! logged here. A warm reader also refuses a head that went back and a history
//! that does not extend the one it verified. A new process has no earlier
//! position to compare with, so it cannot detect such a rollback.

use std::sync::Arc;
use std::time::Instant;

use arco_core::IdentityStorage;
use tokio::sync::Mutex;

use super::StateToken;
use super::control_mvp::{ControlMvpStateStore, PrincipalHead};
use super::principal_authority::{IdentityEvent, IdentityState, PRINCIPAL_EVENTS_KEY};
use crate::error::{CatalogError, Result};
use crate::metastore::events::PrincipalKind;

/// Largest stored block with the identity event log that a server reads: 1 MiB.
///
/// A tenant whose log is larger is refused, so a writer must stay below it.
pub const MAX_IDENTITY_LOG_BYTES: u64 = 1024 * 1024;

/// Current tenant identity could not be established. The caller must refuse.
///
/// The reason is withheld on purpose: it can describe other principals.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("tenant identity is unavailable")]
pub struct TenantIdentityUnavailable;

/// What the tenant authority says about one principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TenantPrincipal<'a> {
    /// The principal is enabled.
    Active {
        /// Stable principal ID.
        principal_id: &'a str,
        /// Principal family. The caller decides which families it admits.
        kind: PrincipalKind,
        /// Revision of this principal's own memberships.
        membership_revision: u64,
        /// Direct groups that are enabled themselves. A group is a principal,
        /// so its own groups are found by looking it up in the same cut.
        groups: Vec<&'a str>,
    },
    /// The principal exists and is disabled. Refuse it.
    Disabled,
    /// The authority has no such principal. Refuse it.
    Unknown,
}

/// One verified position of the tenant identity authority.
pub struct TenantIdentityCut {
    revision: StateToken,
    state: IdentityState,
}

impl TenantIdentityCut {
    /// Tenant-wide identity event sequence. Every identity change advances it,
    /// so equal sequences from one reader mean that identity did not change.
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.revision.logical_sequence()
    }

    /// Exact authority revision, for evidence and for named identity cuts.
    #[must_use]
    pub const fn revision(&self) -> &StateToken {
        &self.revision
    }

    /// Looks up a principal by its stable ID.
    #[must_use]
    pub fn principal(&self, principal_id: &str) -> TenantPrincipal<'_> {
        let Some(principal) = self.state.principals.get(principal_id) else {
            return TenantPrincipal::Unknown;
        };
        if !principal.active {
            return TenantPrincipal::Disabled;
        }
        TenantPrincipal::Active {
            principal_id: &principal.principal_id,
            kind: principal.kind,
            membership_revision: principal.membership_revision,
            groups: principal
                .group_ids
                .iter()
                .filter(|id| {
                    self.state
                        .principals
                        .get(*id)
                        .is_some_and(|group| group.active)
                })
                .map(String::as_str)
                .collect(),
        }
    }

    /// Looks up the principal bound to the exact issuer and subject of a
    /// verified credential.
    #[must_use]
    pub fn subject(&self, issuer: &str, subject: &str) -> TenantPrincipal<'_> {
        self.state
            .bound_principal_id(issuer, subject)
            .map_or(TenantPrincipal::Unknown, |id| self.principal(id))
    }
}

/// The newest verified head and what it selects.
type Verified = (PrincipalHead, Arc<TenantIdentityCut>);

#[derive(Default)]
struct Latest {
    /// Survives a failed refresh, as the floor for the next one.
    verified: Option<Verified>,
    /// When the head request of the last finished refresh started.
    started: Option<Instant>,
    /// When the last finished refresh failed, if it did.
    failed: Option<Instant>,
}

/// Shared reader of one tenant's identity authority.
pub struct TenantIdentityReader {
    kernel: ControlMvpStateStore,
    latest: Mutex<Latest>,
}

impl TenantIdentityReader {
    /// Creates a reader without reading anything.
    ///
    /// # Errors
    /// Returns a validation error for an invalid identity storage capability.
    pub fn new(storage: IdentityStorage) -> Result<Self> {
        Ok(Self {
            kernel: ControlMvpStateStore::new_identity_principals(storage)?,
            latest: Mutex::default(),
        })
    }

    /// Returns tenant identity from a head request that started after `after`.
    ///
    /// Callers queue in order. A queued caller takes the result of a refresh
    /// that started late enough, and otherwise runs the next refresh itself. A
    /// caller that is dropped while it refreshes leaves nothing behind.
    ///
    /// # Errors
    /// Returns [`TenantIdentityUnavailable`] if current identity cannot be
    /// established, or if `after` has not happened yet.
    pub async fn read_after(
        &self,
        after: Instant,
    ) -> std::result::Result<Arc<TenantIdentityCut>, TenantIdentityUnavailable> {
        let arrived = Instant::now();
        if arrived < after {
            return Err(TenantIdentityUnavailable);
        }
        let mut latest = self.latest.lock().await;
        self.answer(&mut latest, after, arrived).await
    }

    async fn answer(
        &self,
        latest: &mut Latest,
        after: Instant,
        arrived: Instant,
    ) -> std::result::Result<Arc<TenantIdentityCut>, TenantIdentityUnavailable> {
        // Strictly later: on an equal clock reading the order is not known.
        if latest.started.is_some_and(|started| started > after) {
            match (&latest.verified, latest.failed) {
                (Some((_, cut)), None) => return Ok(Arc::clone(cut)),
                // Only callers that were waiting share a failure. A later call
                // is a retry, also when it names an old moment.
                (_, Some(failed)) if arrived <= failed => return Err(TenantIdentityUnavailable),
                _ => {}
            }
        }
        let started = Instant::now();
        let refreshed = Box::pin(self.refresh(latest.verified.as_ref())).await;
        latest.started = Some(started);
        if let Ok((head, cut)) = refreshed {
            latest.verified = Some((head, Arc::clone(&cut)));
            latest.failed = None;
            Ok(cut)
        } else {
            latest.failed = Some(Instant::now());
            Err(TenantIdentityUnavailable)
        }
    }

    async fn refresh(&self, verified: Option<&Verified>) -> Result<Verified> {
        // The response holds the head's bytes and version together. The manifest
        // checksum in those bytes identifies the state more exactly than the
        // version, which also changes when only a writer fence moves.
        let head = self.kernel.principal_head().await?;
        if let Some((seen, cut)) = verified {
            if head.went_back_from(seen) {
                return Err(invalid("identity head went back"));
            }
            if head.selects_same_manifest(seen) {
                return Ok((head, Arc::clone(cut)));
            }
        }
        let log = self
            .kernel
            .newest_principal_value(&head, PRINCIPAL_EVENTS_KEY, MAX_IDENTITY_LOG_BYTES)
            .await?;
        let events: Vec<IdentityEvent> =
            serde_json::from_slice(&log).map_err(|_| invalid("identity event log is damaged"))?;
        let mut state = verified.map_or_else(IdentityState::default, |(_, cut)| cut.state.clone());
        if !events.starts_with(&state.events) {
            return Err(invalid("identity history was replaced"));
        }
        let revision = head.token(&self.kernel);
        let known = state.events.len();
        for event in events.into_iter().skip(known) {
            if event.tenant_id != revision.scope().tenant_id() {
                return Err(invalid("foreign tenant identity event"));
            }
            state.apply_event(event)?;
        }
        // The authority writes exactly one identity event per commit, which
        // makes the commit sequence the tenant-wide identity sequence.
        if u64::try_from(state.events.len()) != Ok(revision.logical_sequence()) {
            return Err(invalid("identity events do not cover the head sequence"));
        }
        Ok((head, Arc::new(TenantIdentityCut { revision, state })))
    }
}

fn invalid(message: &str) -> CatalogError {
    CatalogError::InvariantViolation {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests;
