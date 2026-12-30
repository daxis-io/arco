//! Fresh tenant identity for trusted admission and disclosure checks.
//!
//! Share one [`IdentityReader`] per allocated tenant. Sample
//! [`IdentityReader::known_revision`] before pinning the catalog HEAD, take a
//! [`IdentityReader::ticket`] after the pin, then call [`IdentityReader::read`].
//! If the returned revision differs from the sample, pin the catalog again
//! and repeat the whole sequence if its exact version changed. A cut is
//! evidence at a particular point in time. Take a fresh ticket for disclosure.
//!
//! There is no polling, time-based freshness or fallback to a previous HEAD.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use arco_indexed_state::{Authority, CapturedRevision};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use super::records::{
    Metastore, Principal, Subject, metastore_key, principal_key, subject_digest, subject_key,
    valid_metastore, valid_principal,
};
use super::setup::verify_setup;
use crate::metastore::events::{LifecycleState, PrincipalKind};
use crate::metastore::ledger::permission_state::MAX_CHECKPOINT_ROWS;
use crate::storage_allocation::AllocatedTenantIdentity;

const MAX_CALLERS: usize = 256;
const MAX_WAIT: Duration = Duration::from_secs(2);
// A session admits 32 keys total, including both sides of each reservation.
const SESSION_CALLERS: usize = 16;

/// Current identity could not be established. Deny the request without
/// disclosing the failed lookup, which may concern another principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("tenant identity is unavailable")]
pub struct TenantIdentityUnavailable;

type Result<T> = std::result::Result<T, TenantIdentityUnavailable>;

impl From<arco_indexed_state::Error> for TenantIdentityUnavailable {
    fn from(_: arco_indexed_state::Error) -> Self {
        Self
    }
}

impl From<crate::CatalogError> for TenantIdentityUnavailable {
    fn from(_: crate::CatalogError) -> Self {
        Self
    }
}

/// Exact strings from an already verified credential. The trusted caller
/// supplies the configured issuer and claim, never a client-selected binding.
#[derive(Clone, Copy)]
pub struct VerifiedSubject<'a> {
    /// Expected issuer.
    pub issuer: &'a str,
    /// Name of the configured principal claim.
    pub claim: &'a str,
    /// Verified claim value.
    pub subject: &'a str,
}

/// A freshness barrier local to the reader that issued it.
pub struct IdentityTicket {
    owner: Weak<Shared>,
    started: u64,
}

/// One tenant's reader. Clones share the freshness barrier and waiter budget.
#[derive(Clone)]
pub struct IdentityReader {
    shared: Arc<Shared>,
}

struct Shared {
    tenant: String,
    setup: Uuid,
    digest: String,
    authority: Authority,
    callers: Semaphore,
    known: AtomicU64,
    started: AtomicU64,
    failed: AtomicU64,
    // Held only while selecting a pin. Independent point reads on that pin
    // can proceed concurrently. Clearing it before the await covers cancellation.
    latest: Mutex<Option<Arc<CapturedRevision>>>,
}

// The watermark fences older lookups still resolving pages. A dropped future
// (including a deadline) has the same effect as a lost HEAD response.
struct Refresh<'a> {
    failed: &'a AtomicU64,
    number: u64,
    latest: &'a mut Option<Arc<CapturedRevision>>,
}

impl Drop for Refresh<'_> {
    fn drop(&mut self) {
        if self.latest.is_none() {
            self.failed.store(self.number, Ordering::SeqCst);
        }
    }
}

async fn bounded<T>(operation: impl Future<Output = Result<T>>) -> Result<T> {
    let deadline = Instant::now() + MAX_WAIT;
    let result = timeout_at(deadline, operation)
        .await
        .map_err(|_| TenantIdentityUnavailable)?;
    if Instant::now() >= deadline {
        return Err(TenantIdentityUnavailable);
    }
    result
}

impl IdentityReader {
    /// Verify the permanent setup receipt against the allocated operation and
    /// digest before accepting tickets. An initialized empty root is insufficient.
    ///
    /// # Errors
    /// Refuses an unavailable HEAD or a missing, damaged or mismatched setup
    /// record. The check must complete within the reader deadline.
    pub async fn open(root: &AllocatedTenantIdentity) -> Result<Self> {
        Self::from_authority(root, root.authority().clone()).await
    }

    // Only the catalog adapter owns this reader. Its request gate checks
    // registry and claim once per attempt, including plain reads and replays.
    pub(crate) async fn for_serving(root: &AllocatedTenantIdentity) -> Result<Self> {
        root.check_binding()
            .await
            .map_err(|_| TenantIdentityUnavailable)?;
        Self::from_authority(root, root.serving_authority()).await
    }

    async fn from_authority(root: &AllocatedTenantIdentity, authority: Authority) -> Result<Self> {
        bounded(async {
            let mut pin = authority.capture_current().await?;
            verify_setup(root, &mut pin).await?;
            Ok(Self {
                shared: Arc::new(Shared {
                    tenant: root.tenant_id().to_owned(),
                    setup: root.operation_id(),
                    digest: root.setup_digest().to_owned(),
                    authority,
                    callers: Semaphore::new(MAX_CALLERS),
                    known: AtomicU64::new(pin.token().revision()),
                    started: AtomicU64::new(0),
                    failed: AtomicU64::new(0),
                    latest: Mutex::new(None),
                }),
            })
        })
        .await
    }

    /// Last revision proven by this reader. A sample alone grants no access.
    #[must_use]
    pub fn known_revision(&self) -> u64 {
        self.shared.known.load(Ordering::SeqCst)
    }

    /// Mark the barrier immediately after pinning the catalog HEAD.
    #[must_use]
    pub fn ticket(&self) -> IdentityTicket {
        IdentityTicket {
            owner: Arc::downgrade(&self.shared),
            started: self.shared.started.load(Ordering::SeqCst),
        }
    }

    /// Resolve the verified credentials, in input order, on one exact revision.
    /// An empty slice still forces a fresh pin, for example to check readiness.
    ///
    /// # Errors
    /// Refuses a foreign ticket, an exhausted caller or time budget, or a
    /// failure to prove current identity and validate its reservations.
    pub async fn read(
        &self,
        ticket: IdentityTicket,
        callers: &[VerifiedSubject<'_>],
    ) -> Result<IdentityCut> {
        if !ticket.owner.ptr_eq(&Arc::downgrade(&self.shared)) || callers.len() > MAX_CALLERS {
            return Err(TenantIdentityUnavailable);
        }
        let permits = u32::try_from(callers.len().max(1)).map_err(|_| TenantIdentityUnavailable)?;
        let _admitted = self
            .shared
            .callers
            .try_acquire_many(permits)
            .map_err(|_| TenantIdentityUnavailable)?;
        bounded(async {
            let (started, pin) = self.pin_after(ticket.started).await?;
            let mut principals = Vec::with_capacity(callers.len());
            for batch in callers.chunks(SESSION_CALLERS) {
                resolve(
                    &self.shared.authority,
                    &mut pin.new_session(),
                    batch,
                    &mut principals,
                )
                .await?;
            }
            let cut = IdentityCut {
                shared: Arc::clone(&self.shared),
                started,
                pin,
                principals,
            };
            cut.ensure_current()?;
            Ok(cut)
        })
        .await
    }

    async fn pin_after(&self, barrier: u64) -> Result<(u64, Arc<CapturedRevision>)> {
        let shared = &self.shared;
        let failed_at_arrival = shared.failed.load(Ordering::SeqCst);
        let mut latest = shared.latest.lock().await;
        let started = shared.started.load(Ordering::SeqCst);
        if started > barrier {
            if let Some(pin) = latest.as_ref() {
                return Ok((started, Arc::clone(pin)));
            }
            // Waiters share a failed request. A later call can retry, even
            // with an old ticket.
            if shared.failed.load(Ordering::SeqCst) > failed_at_arrival {
                return Err(TenantIdentityUnavailable);
            }
        }

        let next = started.checked_add(1).ok_or(TenantIdentityUnavailable)?;
        *latest = None;
        let refresh = Refresh {
            failed: &shared.failed,
            number: next,
            latest: &mut latest,
        };
        shared.started.store(next, Ordering::SeqCst);
        let pin = shared.authority.capture_current().await?;
        shared.known.store(pin.token().revision(), Ordering::SeqCst);
        let pin = Arc::new(pin);
        *refresh.latest = Some(Arc::clone(&pin));
        drop(refresh);
        drop(latest);
        Ok((next, pin))
    }
}

/// Immutable, verified selection. No identity operation on the cut repins HEAD.
pub struct IdentityCut {
    started: u64,
    shared: Arc<Shared>,
    pin: Arc<CapturedRevision>,
    principals: Vec<Option<Principal>>,
}

impl IdentityCut {
    // A newer failed refresh also fences work that suspended after subject
    // resolution, including administrator lookups on packed pages.
    pub(crate) fn ensure_current(&self) -> Result<()> {
        if self.shared.failed.load(Ordering::SeqCst) > self.started {
            return Err(TenantIdentityUnavailable);
        }
        Ok(())
    }

    pub(crate) fn matches_root(&self, root: &AllocatedTenantIdentity) -> bool {
        self.shared.tenant == root.tenant_id()
            && self.shared.setup == root.operation_id()
            && self.shared.digest == root.setup_digest()
    }

    pub(crate) async fn bound_kind(
        &self,
        id: &str,
        issuer: &str,
        claim: &str,
    ) -> Result<Option<PrincipalKind>> {
        let _admitted = self.admit_lookup()?;
        bounded(async {
            self.lookup_kind(&mut self.pin.new_session(), id, issuer, claim)
                .await
        })
        .await
    }

    /// Tenant-wide identity sequence, suitable for admission evidence.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.pin.token().revision()
    }

    /// Active principal at this input index, or none for unknown, disabled or
    /// out-of-range callers. The caller still checks authorization for the kind.
    #[must_use]
    pub fn principal(&self, index: usize) -> Option<&Principal> {
        self.principals.get(index)?.as_ref()
    }

    // A shared cut can have concurrent readiness checks even after the
    // original read has returned. Charge them to the same caller budget.
    fn admit_lookup(&self) -> Result<tokio::sync::SemaphorePermit<'_>> {
        self.shared
            .callers
            .try_acquire()
            .map_err(|_| TenantIdentityUnavailable)
    }

    /// Check the immutable registration against the exact metastore allocation.
    ///
    /// # Errors
    /// Refuses invalid identifiers or a registration that cannot be read
    /// and validated within the deadline.
    pub async fn registered(&self, id: &str, operation_id: Uuid) -> Result<bool> {
        if operation_id.is_nil() {
            return Err(TenantIdentityUnavailable);
        }
        Ok(self.registration(id).await? == Some(operation_id))
    }

    // A legacy bootstrap must distinguish an absent registration from a
    // registration for a different allocation. Both fail an exact match.
    pub(crate) async fn registration(&self, id: &str) -> Result<Option<Uuid>> {
        if !valid_metastore(id) {
            return Err(TenantIdentityUnavailable);
        }
        let _admitted = self.admit_lookup()?;
        bounded(async {
            let row = point(&mut self.pin.new_session(), &metastore_key(id)).await?;
            let Some(bytes) = row else {
                return Ok(None);
            };
            let registered = Metastore::decode(&bytes)?;
            if registered.id != id {
                return Err(TenantIdentityUnavailable);
            }
            Ok(Some(registered.operation_id))
        })
        .await
    }

    /// Does at least one listed metastore administrator have an active,
    /// reciprocal reservation at the configured issuer and claim?
    ///
    /// # Errors
    /// Refuses lists larger than the bounded permission projection, invalid
    /// IDs, inconsistent reservations and exhausted caller or time budgets.
    pub async fn active_administrator(
        &self,
        ids: &[String],
        issuer: &str,
        claim: &str,
    ) -> Result<bool> {
        self.check_administrators(ids.iter().map(|id| (id.as_str(), None)), issuer, claim)
            .await
    }

    pub(crate) async fn ready_administrator(
        &self,
        ids: &std::collections::BTreeMap<String, PrincipalKind>,
        issuer: &str,
        claim: &str,
    ) -> Result<bool> {
        self.check_administrators(
            ids.iter().map(|(id, kind)| (id.as_str(), Some(*kind))),
            issuer,
            claim,
        )
        .await
    }

    async fn check_administrators<'a>(
        &self,
        ids: impl ExactSizeIterator<Item = (&'a str, Option<PrincipalKind>)> + Send,
        issuer: &str,
        claim: &str,
    ) -> Result<bool> {
        if ids.len() > MAX_CHECKPOINT_ROWS {
            return Err(TenantIdentityUnavailable);
        }
        let _admitted = self.admit_lookup()?;
        bounded(async {
            let mut session = self.pin.new_session();
            for (index, (id, expected)) in ids.enumerate() {
                if index != 0 && index % SESSION_CALLERS == 0 {
                    // Check the deadline even when every page is a cache hit.
                    tokio::task::yield_now().await;
                    session = self.pin.new_session();
                }
                if let Some(kind @ (PrincipalKind::User | PrincipalKind::ServicePrincipal)) =
                    self.lookup_kind(&mut session, id, issuer, claim).await?
                    && expected.is_none_or(|e| e == kind)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
    }

    async fn lookup_kind(
        &self,
        session: &mut CapturedRevision,
        id: &str,
        issuer: &str,
        claim: &str,
    ) -> Result<Option<PrincipalKind>> {
        if !valid_principal(id) {
            return Err(TenantIdentityUnavailable);
        }
        let Some(bytes) = point(session, &principal_key(id)).await? else {
            return Ok(None);
        };
        let principal = Principal::decode(&bytes)?;
        if principal.id != id {
            return Err(TenantIdentityUnavailable);
        }
        if principal.status != LifecycleState::Active {
            return Ok(None);
        }
        let row = point(session, &subject_key(&principal.subject))
            .await?
            .ok_or(TenantIdentityUnavailable)?;
        let binding = Subject::decode(&row)?;
        let digest = subject_digest(
            &self.shared.authority,
            &binding.issuer,
            &binding.claim,
            &binding.subject,
        )?;
        if binding.principal != id || digest != principal.subject {
            return Err(TenantIdentityUnavailable);
        }
        Ok((binding.issuer == issuer && binding.claim == claim).then_some(principal.kind))
    }
}

async fn point(session: &mut CapturedRevision, key: &str) -> Result<Option<Vec<u8>>> {
    session
        .get_many(&[key])
        .await?
        .pop()
        .ok_or(TenantIdentityUnavailable)
}

async fn resolve(
    authority: &Authority,
    session: &mut CapturedRevision,
    callers: &[VerifiedSubject<'_>],
    results: &mut Vec<Option<Principal>>,
) -> Result<()> {
    use super::records::{valid_binding, valid_provider};

    let mut lookups = Vec::with_capacity(callers.len());
    for caller in callers {
        let index = results.len();
        results.push(None);
        let digest = match subject_digest(authority, caller.issuer, caller.claim, caller.subject) {
            Ok(digest) => digest,
            Err(error) => {
                // An empty or oversized subject cannot own a reservation.
                // A bad provider configuration still invalidates the batch.
                if valid_provider(caller.issuer, caller.claim)
                    && !valid_binding(caller.issuer, caller.claim, caller.subject)
                {
                    continue;
                }
                return Err(error.into());
            }
        };
        lookups.push((index, caller, digest));
    }
    if lookups.is_empty() {
        return Ok(());
    }
    let keys: Vec<_> = lookups.iter().map(|(_, _, d)| subject_key(d)).collect();
    let refs: Vec<_> = keys.iter().map(String::as_str).collect();
    let subjects = session.get_many(&refs).await?;
    let mut reserved = Vec::new();
    for ((index, caller, digest), bytes) in lookups.into_iter().zip(subjects) {
        let Some(bytes) = bytes else { continue };
        let binding = Subject::decode(&bytes)?;
        if binding.issuer != caller.issuer
            || binding.claim != caller.claim
            || binding.subject != caller.subject
        {
            return Err(TenantIdentityUnavailable);
        }
        reserved.push((index, binding.principal, digest));
    }
    if reserved.is_empty() {
        return Ok(());
    }
    let keys: Vec<_> = reserved
        .iter()
        .map(|(_, id, _)| principal_key(id))
        .collect();
    let refs: Vec<_> = keys.iter().map(String::as_str).collect();
    let principals = session.get_many(&refs).await?;
    for ((index, id, digest), bytes) in reserved.into_iter().zip(principals) {
        let principal = Principal::decode(&bytes.ok_or(TenantIdentityUnavailable)?)?;
        if principal.id != id || principal.subject != digest {
            return Err(TenantIdentityUnavailable);
        }
        if principal.status == LifecycleState::Active {
            *results.get_mut(index).ok_or(TenantIdentityUnavailable)? = Some(principal);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
