//! Authoritative compiled permission views for the Unity Catalog facade.
//!
//! Every UC authorization decision evaluates a [`CompiledPermissionSet`]. Until
//! this module existed, the only way to supply one was
//! [`crate::UnityCatalogState::with_compiled_permissions`], which the
//! production server wiring never called: `UnityCatalogState::new` left
//! `compiled_permissions` at `None`, so `require_authz` short-circuited to
//! `permissions_unavailable` and *every* authorized UC route — including the
//! storage-governance projection republish recovery route — was permanently
//! deny-closed in a deployed server, even for a METASTORE `Manage`
//! administrator.
//!
//! A [`CompiledPermissionSource`] closes that gap. It is resolved per request
//! scope (tenant + workspace), so one process serving several scopes never
//! evaluates one scope's grants against another's, and it stays fail-closed:
//! an absent source, an unreadable ledger, or a compilation failure yields no
//! permission view and the caller is denied.
//!
//! # Refresh lifecycle
//!
//! [`MetastorePermissionSource`] is authoritative-by-replay rather than
//! eventually consistent. On each request it reads the scope's latest
//! committed metastore ledger watermark and reuses its cached compiled view
//! only while that watermark is unchanged; any committed grant, revocation, or
//! principal-lifecycle event advances the watermark and forces a recompile on
//! the next request. The compiled view therefore carries the same watermark
//! the credential-vending path compares against
//! (`authz_*_denial_reason_for_watermark`), so a view that lags a committed
//! event is rejected as stale instead of being served.
//!
//! Concurrent cache misses can share one refresh for the same tenant,
//! workspace, and observed watermark. A request waits for at most one such
//! refresh and receives its successful view directly, even if a different
//! watermark now occupies the cache. If the leader exits without publishing
//! a view, waiters can replay concurrently, each with up to 16 event GETs
//! in flight. Cache hits require exact watermark equality, including after
//! a ledger restore to a lower sequence.
//!
//! # Unfinished bootstrap
//!
//! Bootstrap grants land one at a time. On a root with a format marker, the
//! compiled view is refused while a bootstrap is unfinished, so its new
//! administrator cannot act, or append events that would stop it. A root
//! without a marker still serves the partial view, but only to the request that
//! read the marker and the receipt itself. The view is neither cached nor given
//! to requests waiting on the same refresh: the marker may have been published
//! before they arrived.
//!
//! A tenant-bound receipt requires pinned authorization from preparation
//! onward, even if the ledger watermark is unchanged. Late waiters and
//! legacy cache hits check the authority again before returning a view.
//! Indexed requests use their checked pins directly.
//!
//! # Enforcing authorization
//!
//! [`CompiledPermissionSource::enforcing_authorizer`] never uses the replay or
//! cache above. It decides only on state that [`MetastoreLedger::enforcing_state`]
//! proved for the ledger position that the caller names, and it reads the format
//! marker again on every call. It does not look for later ledger entries: the
//! caller's own state says which position counts.
//!
//! The last proven view is reused for the same position (sequence and event
//! ID). That is sound because ledger events are immutable: the same position
//! names the same prefix. For a later position only the entries after it are
//! read, once the ledger shows that the proven position is still in it. A
//! failed proof is never cached.
//!
//! Mounted indexed requests carry a [`PermissionPin`] from the checked HEAD.
//! A miss or an older pin proves its checkpoint and bounded suffix. A warm
//! advance can prove the checkpoint locally or skip a long gap. Eviction
//! never removes a scope's position witness.

mod cache;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock, Weak};

use arco_catalog::authz::compiler::{
    CompiledPermissionSet, PermissionCompileInput, SecurableObject, TypedIndexInput,
    compile_permissions, compile_typed_index,
};
use arco_catalog::authz::enforce::{CatalogAuthorizer, DecisionMode, PermissionView};
use arco_catalog::authz::formats::{
    FormatAccess, load_format_marker, load_legacy_format_gate, load_required_format_gate,
};
use arco_catalog::error::{CatalogError, Result};
use arco_catalog::identity::memberships::IdentitySnapshot;
use arco_catalog::metastore::events::{LifecycleState, MetastoreEvent, PrincipalRecord};
use arco_catalog::metastore::ledger::permission_checkpoint::PermissionPin;
use arco_catalog::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use arco_catalog::metastore::replay::MetastoreState;
use arco_core::storage::StorageBackend;
use arco_core::{ControlPlaneScope, ScopedStorage};
use tokio::sync::watch;

/// Securable object type of the metastore root.
const METASTORE_OBJECT_TYPE: &str = "METASTORE";

/// An immutable workspace marker check for one indexed request.
///
/// Never share this across requests. The permission source and
/// authorization decisions are still evaluated at every pin.
#[derive(Default)]
pub struct RequestMarker(std::sync::OnceLock<MarkerCheck>);

struct MarkerCheck {
    storage: Arc<dyn StorageBackend>,
    scope: ControlPlaneScope,
    position: MetastoreLedgerWatermark,
}

/// Resolves the authoritative compiled permission view for one request scope.
///
/// Implementations must be scope-correct: the view returned for
/// `(tenant, workspace)` must be compiled only from that scope's authoritative
/// state.
#[async_trait::async_trait]
pub trait CompiledPermissionSource: Send + Sync + 'static {
    /// Whether this scope requires permission views bound to tenant identity.
    ///
    /// This binding is fixed for the lifetime of the source. An identity-aware
    /// source must validate the current authenticated identity cut, even on a
    /// cache hit, and attach the cut actually used to compile each view.
    fn requires_tenant_identity_cut(&self, _tenant: &str, _workspace: &str) -> bool {
        false
    }

    /// Returns the compiled permission view for a tenant/workspace scope.
    ///
    /// # Errors
    ///
    /// Returns an error when the scope's authoritative state cannot be read or
    /// compiled. Callers treat any error as "no permission view" and deny.
    async fn compiled_permissions(
        &self,
        tenant: &str,
        workspace: &str,
    ) -> Result<Arc<CompiledPermissionSet>>;

    /// Loads the enforcing authorizer for one metastore scope and exactly one
    /// ledger position, never for an earlier or a later one.
    ///
    /// The position must come from the state that the request is pinned to.
    /// Call it again when that is pinned again, also for a retry or a replay.
    /// The result decides only for callers and objects of `scope`.
    ///
    /// The default refuses, so a source that cannot supply proven evidence
    /// never enforces on weaker evidence.
    ///
    /// # Errors
    ///
    /// Returns an error when the evidence is missing, stale, unreadable or
    /// unsupported for the scope. Callers must refuse the request. The error
    /// is for the operator: it can say whether the root exists, so it must not
    /// reach a caller who is not authorized.
    async fn enforcing_authorizer(
        &self,
        _scope: &ControlPlaneScope,
        _position: &MetastoreLedgerWatermark,
    ) -> Result<CatalogAuthorizer> {
        Err(enforcement_unavailable(
            "this permission source has no enforcing view",
        ))
    }

    /// Loads enforcing evidence at each pin of one indexed request.
    ///
    /// # Errors
    /// Fails closed under the same conditions as [`Self::enforcing_authorizer`].
    async fn enforcing_for_request(
        &self,
        scope: &ControlPlaneScope,
        pin: &PermissionPin,
        _marker: &RequestMarker,
    ) -> Result<CatalogAuthorizer> {
        self.enforcing_authorizer(scope, pin.position()).await
    }
}

fn enforcement_unavailable(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("enforcing authorization is unavailable: {message}"),
    }
}

/// Resolves and admits a source's compiled permission view for one request
/// scope.
///
/// This is the single admission rule shared by the UC facade and the native
/// `/api/v1` routes. A view is admitted only when its tenant identity binding
/// matches the source's declared requirement. Resolution errors and binding
/// mismatches return `None`, which every caller treats as a denial, so an
/// unreadable or unexpected view is fail-closed.
pub async fn resolve_admitted_permissions(
    source: &dyn CompiledPermissionSource,
    surface: &'static str,
    tenant: &str,
    workspace: &str,
    request_id: &str,
) -> Option<Arc<CompiledPermissionSet>> {
    match source.compiled_permissions(tenant, workspace).await {
        Ok(permissions) => {
            let required = source.requires_tenant_identity_cut(tenant, workspace);
            if permissions.admits_tenant_identity_cut(tenant, required) {
                Some(permissions)
            } else {
                tracing::warn!(
                    request_id = %request_id,
                    "invalid tenant identity cut on a compiled permission view"
                );
                None
            }
        }
        Err(error) => {
            let reason = permission_view_failure_reason(&error);
            arco_catalog::metrics::record_permission_view_unavailable(surface, reason);
            tracing::warn!(
                internal_error = %error,
                reason,
                tenant,
                workspace,
                request_id = %request_id,
                "compiled permission view unavailable; denying closed"
            );
            None
        }
    }
}

/// Stable metric and log label for why a compiled permission view could not
/// be resolved.
pub(crate) fn permission_view_failure_reason(error: &CatalogError) -> &'static str {
    match error {
        CatalogError::InvariantViolation { .. } => "invariant_violation",
        CatalogError::Storage { .. } => "storage",
        CatalogError::Serialization { .. } => "serialization",
        CatalogError::RequestFailed {
            http_status: 403, ..
        } => "denied",
        _ => "other",
    }
}

/// Production [`CompiledPermissionSource`] backed by the metastore ledger.
///
/// Compiles ownership and grants from the replayed authoritative metastore
/// state of the request scope, keyed and invalidated by that scope's ledger
/// watermark. See the module docs for the refresh lifecycle.
pub struct MetastorePermissionSource {
    tenant_setup: Option<uuid::Uuid>,
    storage: Arc<dyn StorageBackend>,
    cached: RwLock<BTreeMap<ScopeKey, CachedPermissionView>>,
    refreshing: Mutex<BTreeMap<RefreshKey, PendingRefresh>>,
    enforcing: Mutex<BTreeMap<ScopeKey, EnforcingSlot>>,
}

type EnforcingSlot = Arc<EnforcingScope>;

/// Positions that were asked for and are in no proven prefix yet. Healthy
/// traffic needs one or two.
const MAX_UNPROVEN_POSITIONS: usize = 8;

#[derive(Default)]
struct PendingPositions {
    entries: Vec<MetastoreLedgerWatermark>,
    // Once an observation no longer fits, no later replay can prove all of them.
    lost: bool,
}

fn position_limit() -> CatalogError {
    enforcement_unavailable("too many ledger positions could not be proven")
}

#[derive(Default)]
struct EnforcingScope {
    /// Every later prefix must contain these entries, also if their own load
    /// failed or was cancelled. Otherwise another ledger could take their place.
    asked: Mutex<PendingPositions>,
    /// The last proven view. The lock is held while a new view is proven, so
    /// concurrent requests share one replay.
    proven: tokio::sync::Mutex<Option<ProvenView>>,
}

impl EnforcingScope {
    fn asked(&self) -> Result<std::sync::MutexGuard<'_, PendingPositions>> {
        let asked = self
            .asked
            .lock()
            .map_err(|_| enforcement_unavailable("the position record is poisoned"))?;
        if asked.lost {
            return Err(position_limit());
        }
        Ok(asked)
    }

    /// Records a position before anything is read for it.
    fn ask(&self, position: &MetastoreLedgerWatermark) -> Result<()> {
        let mut asked = self.asked()?;
        if asked.entries.contains(position) {
            return Ok(());
        }
        if asked
            .entries
            .iter()
            .any(|known| known.sequence == position.sequence)
        {
            return Err(another_entry());
        }
        if asked.entries.len() >= MAX_UNPROVEN_POSITIONS {
            asked.lost = true;
            return Err(position_limit());
        }
        asked.entries.push(position.clone());
        drop(asked);
        Ok(())
    }

    /// Proves that the prefix up to `position`, whose last entries are `later`,
    /// contains every position before it that was asked for.
    async fn settle(
        &self,
        ledger: &MetastoreLedger,
        position: &MetastoreLedgerWatermark,
        later: &[MetastoreEvent],
    ) -> Result<()> {
        let mut before = self.asked()?.entries.clone();
        before.retain(|known| known.sequence <= position.sequence);
        for known in &before {
            let entry = later.iter().find(|event| event.sequence == known.sequence);
            match entry {
                Some(event) if event.event_id != known.event_id => return Err(another_entry()),
                None if known != position => {
                    // Verify the reservation, scoped event and intent together,
                    // including positions outside the incremental replay.
                    Box::pin(ledger.enforcing_successor(known, known)).await?;
                }
                _ => {}
            }
        }
        self.asked()?
            .entries
            .retain(|known| !before.contains(known));
        Ok(())
    }
}

fn another_entry() -> CatalogError {
    enforcement_unavailable("the ledger position names another entry than before")
}

/// A proven prefix. The state is kept so that a later prefix needs only the
/// entries after this one.
struct ProvenView {
    pin: Option<PermissionPin>,
    position: MetastoreLedgerWatermark,
    projection: ProjectionCache,
}

struct Projection {
    state: MetastoreState,
    view: PermissionView,
}

enum ProjectionCache {
    Indexed(cache::Cached<Projection>),
    Legacy(Arc<Projection>),
}

impl ProjectionCache {
    fn get(&self) -> Option<Arc<Projection>> {
        match self {
            Self::Indexed(entry) => entry.get(),
            Self::Legacy(entry) => Some(Arc::clone(entry)),
        }
    }
}

// Each indexed projection contains at most 1 MiB of encoded state and
// 4,096 input rows. Keep the position witness even after evicting its data.
static INDEXED_PROJECTIONS: cache::Budget<Projection> = cache::Budget::new(16, 64);

type ScopeKey = (String, String);
type RefreshKey = (ScopeKey, Option<(u64, String)>);
type RefreshView = Option<Arc<CompiledPermissionSet>>;

struct PendingRefresh {
    leader: Weak<watch::Sender<RefreshView>>,
    checking_receipt: bool,
}

enum PermissionRefresh {
    Leader(Arc<watch::Sender<RefreshView>>),
    Waiter {
        completion: watch::Receiver<RefreshView>,
        recheck: bool,
    },
}

struct CachedPermissionView {
    ledger_watermark: Option<MetastoreLedgerWatermark>,
    permissions: Arc<CompiledPermissionSet>,
}

impl std::fmt::Debug for MetastorePermissionSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetastorePermissionSource").finish()
    }
}

impl MetastorePermissionSource {
    /// A new isolated cache for a server bound to a checked tenant allocation.
    #[must_use]
    pub fn for_tenant_identity(storage: Arc<dyn StorageBackend>, setup: uuid::Uuid) -> Self {
        Self {
            tenant_setup: Some(setup),
            ..Self::new(storage)
        }
    }

    /// Creates a permission source over a storage backend.
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            tenant_setup: None,
            storage,
            cached: RwLock::new(BTreeMap::new()),
            refreshing: Mutex::new(BTreeMap::new()),
            enforcing: Mutex::new(BTreeMap::new()),
        }
    }

    fn cached_at_watermark(
        &self,
        key: &ScopeKey,
        watermark: Option<&MetastoreLedgerWatermark>,
    ) -> Option<Arc<CompiledPermissionSet>> {
        let cached = self.cached.read().ok()?;
        let hit = cached
            .get(key)
            .filter(|entry| entry.ledger_watermark.as_ref() == watermark)
            .map(|entry| Arc::clone(&entry.permissions));
        drop(cached);
        hit
    }

    /// Returns a synchronous recorder bound to the same ledger witness that
    /// enforces requests. The allocation verifier calls it before page reads.
    ///
    /// # Errors
    /// Refuses an unavailable witness or a metastore outside this workspace.
    pub fn position_recorder(
        &self,
        scope: &ControlPlaneScope,
    ) -> Result<impl Fn(&MetastoreLedgerWatermark) -> bool + Send + Sync + 'static + use<>> {
        if scope.metastore_id() != scope.workspace_id() {
            return Err(enforcement_unavailable(
                "the metastore ID must equal the workspace ID",
            ));
        }
        let slot = self.enforcing_slot(scope)?;
        Ok(move |position: &MetastoreLedgerWatermark| slot.ask(position).is_ok())
    }

    fn enforcing_slot(&self, scope: &ControlPlaneScope) -> Result<EnforcingSlot> {
        let key = (scope.tenant_id().into(), scope.workspace_id().into());
        let mut slots = self
            .enforcing
            .lock()
            .map_err(|_| enforcement_unavailable("the view cache is poisoned"))?;
        let slot = Arc::clone(slots.entry(key).or_default());
        drop(slots);
        Ok(slot)
    }

    fn join_refresh(&self, key: &RefreshKey) -> Result<PermissionRefresh> {
        let mut refreshing = self.refreshing.lock().map_err(|_| refresh_poisoned())?;
        if let Some(pending) = refreshing.get(key)
            && let Some(leader) = pending.leader.upgrade()
        {
            let recheck = pending.checking_receipt;
            drop(refreshing);
            return Ok(PermissionRefresh::Waiter {
                completion: leader.subscribe(),
                recheck,
            });
        }
        // Discard completed or cancelled refreshes when registering a new one.
        refreshing.retain(|_, pending| pending.leader.strong_count() != 0);
        let leader = Arc::new(watch::Sender::new(None));
        refreshing.insert(
            key.clone(),
            PendingRefresh {
                leader: Arc::downgrade(&leader),
                checking_receipt: false,
            },
        );
        drop(refreshing);
        Ok(PermissionRefresh::Leader(leader))
    }

    // Waiters arriving after the leader starts its receipt check may have
    // arrived after a tenant binding. They may share replay, but need their
    // own check before using a published result.
    fn mark_receipt_check(&self, key: &RefreshKey) -> Result<()> {
        let mut refreshing = self.refreshing.lock().map_err(|_| refresh_poisoned())?;
        let pending = refreshing
            .get_mut(key)
            .ok_or_else(|| CatalogError::InvariantViolation {
                message: "permission refresh leader is missing".into(),
            })?;
        pending.checking_receipt = true;
        drop(refreshing);
        Ok(())
    }

    fn require_unpinned_source(&self) -> Result<()> {
        if self.tenant_setup.is_some() {
            return Err(enforcement_unavailable(
                "tenant identity requires a pinned request",
            ));
        }
        Ok(())
    }
}

fn refresh_poisoned() -> CatalogError {
    CatalogError::InvariantViolation {
        message: "permission refresh registry is poisoned".into(),
    }
}

async fn legacy_refresh_shareable(
    ledger: &MetastoreLedger,
    storage: &ScopedStorage,
) -> Result<bool> {
    match ledger.legacy_bootstrap_unfinished().await {
        Ok(false) => Ok(true),
        Ok(true) if load_format_marker(storage).await?.is_none() => Ok(false),
        Ok(true) => Err(CatalogError::PreconditionFailed {
            message: "the permission ledger bootstrap has not finished".into(),
        }),
        Err(error @ CatalogError::Storage { .. })
            if load_format_marker(storage).await?.is_none() =>
        {
            // A legacy backend may deny HEAD even though GET can prove
            // absence. Never fall back if GET cannot exclude tenant binding.
            ledger.require_legacy_bootstrap().await?;
            tracing::warn!(
                internal_error = %error,
                tenant = storage.tenant_id(),
                workspace = storage.workspace_id(),
                "bootstrap receipt probe failed, permissions are replayed for every request"
            );
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

#[async_trait::async_trait]
impl CompiledPermissionSource for MetastorePermissionSource {
    async fn compiled_permissions(
        &self,
        tenant: &str,
        workspace: &str,
    ) -> Result<Arc<CompiledPermissionSet>> {
        self.require_unpinned_source()?;
        let scope = ControlPlaneScope::workspace_alias(tenant, workspace).map_err(|err| {
            CatalogError::Validation {
                message: err.to_string(),
            }
        })?;
        let storage =
            ScopedStorage::new(Arc::clone(&self.storage), tenant, workspace).map_err(|err| {
                CatalogError::Validation {
                    message: err.to_string(),
                }
            })?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let key = (tenant.to_string(), workspace.to_string());
        let latest = if self
            .cached
            .read()
            .is_ok_and(|cache| cache.contains_key(&key))
        {
            ledger.cached_permission_watermark().await?
        } else {
            ledger.latest_watermark().await?
        };

        if let Some(cached) = self.cached_at_watermark(&key, latest.as_ref()) {
            ledger.require_legacy_bootstrap().await?;
            return Ok(cached);
        }

        let refresh_key = (
            key.clone(),
            latest
                .as_ref()
                .map(|watermark| (watermark.sequence, watermark.event_id.clone())),
        );
        let leader = match self.join_refresh(&refresh_key)? {
            PermissionRefresh::Leader(leader) => Some(leader),
            PermissionRefresh::Waiter {
                mut completion,
                recheck,
            } => {
                // The channel retains a published view after the leader exits.
                let published = completion
                    .wait_for(Option::is_some)
                    .await
                    .ok()
                    .and_then(|view| view.clone());
                if let Some(view) = published {
                    if recheck {
                        ledger.require_legacy_bootstrap().await?;
                    }
                    return Ok(view);
                }
                None
            }
        };
        let mut shareable = true;
        let compiled = if let Some(cached) = self.cached_at_watermark(&key, latest.as_ref()) {
            if leader.is_some() {
                self.mark_receipt_check(&refresh_key)?;
            }
            ledger.require_legacy_bootstrap().await?;
            cached
        } else {
            let state = ledger.replay().await?;
            let watermark = latest.as_ref().map(|watermark| watermark.event_id.as_str());
            if state.ledger_watermark.as_deref() != watermark {
                return Err(CatalogError::CasFailed {
                    message: "permission ledger changed during replay".into(),
                });
            }
            if leader.is_some() {
                self.mark_receipt_check(&refresh_key)?;
            }
            shareable = legacy_refresh_shareable(&ledger, &storage).await?;
            let compiled = Arc::new(compile_scope_permissions(
                &scope,
                &state,
                watermark.unwrap_or_default(),
            )?);
            if shareable && let Ok(mut cached) = self.cached.write() {
                cached.insert(
                    key,
                    CachedPermissionView {
                        ledger_watermark: latest,
                        permissions: Arc::clone(&compiled),
                    },
                );
            }
            compiled
        };
        // Otherwise the dropped channel makes each waiter load for itself.
        if shareable && let Some(leader) = leader {
            leader.send_replace(Some(Arc::clone(&compiled)));
        }
        Ok(compiled)
    }

    async fn enforcing_authorizer(
        &self,
        scope: &ControlPlaneScope,
        position: &MetastoreLedgerWatermark,
    ) -> Result<CatalogAuthorizer> {
        self.require_unpinned_source()?;
        self.load_enforcing(scope, position, None).await
    }

    async fn enforcing_for_request(
        &self,
        scope: &ControlPlaneScope,
        pin: &PermissionPin,
        marker: &RequestMarker,
    ) -> Result<CatalogAuthorizer> {
        pin.validate_read()?;
        self.load_enforcing(scope, pin.position(), Some((marker, pin)))
            .await
    }
}

impl MetastorePermissionSource {
    async fn load_enforcing(
        &self,
        scope: &ControlPlaneScope,
        position: &MetastoreLedgerWatermark,
        indexed: Option<(&RequestMarker, &PermissionPin)>,
    ) -> Result<CatalogAuthorizer> {
        // This source reads the workspace ledger root, so the workspace must
        // be the metastore. Any other metastore would be decided on grants
        // that were not made for it.
        if scope.metastore_id() != scope.workspace_id() {
            return Err(enforcement_unavailable(
                "the metastore ID must equal the workspace ID",
            ));
        }
        let storage = ScopedStorage::new(
            Arc::clone(&self.storage),
            scope.tenant_id(),
            scope.workspace_id(),
        )?;
        let slot = self.enforcing_slot(scope)?;
        slot.ask(position)?;
        // Identity bindings are only written behind the marker, so evidence
        // from a scope without one cannot be verified.
        if let Some((marker, _)) = indexed {
            if !marker.0.get().is_some_and(|check| {
                Arc::ptr_eq(&check.storage, &self.storage)
                    && &check.scope == scope
                    && &check.position == position
            }) {
                load_required_format_gate(&storage, FormatAccess::Read).await?;
                let _ = marker.0.set(MarkerCheck {
                    storage: Arc::clone(&self.storage),
                    scope: scope.clone(),
                    position: position.clone(),
                });
            }
        } else if !load_legacy_format_gate(&storage, FormatAccess::Read)
            .await?
            .is_active()
        {
            return Err(enforcement_unavailable("the scope has no format marker"));
        }
        let mut ledger = MetastoreLedger::new(storage)?;
        if let Some(setup) = self.tenant_setup {
            ledger = ledger.expect_tenant_identity(setup);
        }
        let pin = indexed.map(|(_, pin)| pin);
        let ledger = if pin.is_some() {
            ledger.with_bounded_evidence()
        } else {
            ledger
        };
        slot.resolve(scope, &ledger, position, pin).await
    }
}

impl EnforcingScope {
    async fn resolve(
        &self,
        scope: &ControlPlaneScope,
        ledger: &MetastoreLedger,
        position: &MetastoreLedgerWatermark,
        pin: Option<&PermissionPin>,
    ) -> Result<CatalogAuthorizer> {
        let mut proven = self.proven.lock().await;
        let cached = proven.as_ref().and_then(|known| known.projection.get());
        let mut later = Vec::new();
        let state = match (proven.as_ref(), cached) {
            (Some(known), Some(data))
                if known.position == *position && known.pin.as_ref() == pin =>
            {
                if pin.is_none() {
                    ledger.require_legacy_bootstrap().await?;
                }
                self.asked()?.entries.retain(|asked| asked != position);
                return Ok(enforce(data.view.clone()));
            }
            (Some(known), _)
                if known.position.sequence == position.sequence && known.position != *position =>
            {
                return Err(another_entry());
            }
            (Some(known), _) if known.position.sequence > position.sequence => {
                // An overtaken request proves its older pin independently.
                // It must not replace the newer cached view.
                drop(proven);
                let state = Box::pin(load_prefix(ledger, position, pin)).await?;
                let view = compile_enforcing_view(scope, &state, position)?;
                self.settle(ledger, position, &[]).await?;
                return Ok(enforce(view));
            }
            (Some(known), Some(data)) if known.pin.is_none() && pin.is_none() => {
                ledger.require_legacy_bootstrap().await?;
                later = Box::pin(ledger.enforcing_successor(&known.position, position)).await?;
                let mut state = data.state.clone();
                for event in &later {
                    state.apply_event(event);
                }
                state
            }
            (Some(known), Some(data))
                if known.position.sequence < position.sequence
                    && known
                        .pin
                        .as_ref()
                        .zip(pin)
                        .is_some_and(|(old, new)| old.same_allocation(new)) =>
            {
                let (old, new) = known.pin.as_ref().zip(pin).ok_or_else(another_entry)?;
                let pending = self.asked()?.entries.clone();
                let (state, events) =
                    Box::pin(ledger.refresh_indexed_permissions(old, &data.state, new, &pending))
                        .await?;
                later = events;
                state
            }
            (known, _) => {
                // A jump need not walk the gap, but a new proof must not
                // silently forget a previously witnessed ledger position.
                if let Some(known) = known.filter(|known| known.position != *position) {
                    Box::pin(ledger.enforcing_successor(&known.position, &known.position)).await?;
                }
                Box::pin(load_prefix(ledger, position, pin)).await?
            }
        };
        let view = compile_enforcing_view(scope, &state, position)?;
        self.settle(ledger, position, &later).await?;
        let data = Projection {
            state,
            view: view.clone(),
        };
        // No await between releasing the superseded projection and recording
        // its successor. A full budget may evict data, never the witness.
        drop(proven.take());
        let projection = if pin.is_some() {
            ProjectionCache::Indexed(INDEXED_PROJECTIONS.insert(scope.tenant_id(), data))
        } else {
            ProjectionCache::Legacy(Arc::new(data))
        };
        *proven = Some(ProvenView {
            pin: pin.cloned(),
            position: position.clone(),
            projection,
        });
        drop(proven);
        Ok(enforce(view))
    }
}

async fn load_prefix(
    ledger: &MetastoreLedger,
    position: &MetastoreLedgerWatermark,
    pin: Option<&PermissionPin>,
) -> Result<MetastoreState> {
    match pin {
        Some(pin) => ledger.indexed_permissions(pin).await,
        None => ledger.enforcing_state(position).await,
    }
}

fn enforce(view: PermissionView) -> CatalogAuthorizer {
    CatalogAuthorizer::new(view, DecisionMode::Enforce, false)
}

/// Compiles a proven state for the enforcing evaluator, with the identity
/// bindings the ledger records. A principal without one stays unbound, which
/// the evaluator refuses.
fn compile_enforcing_view(
    scope: &ControlPlaneScope,
    state: &MetastoreState,
    position: &MetastoreLedgerWatermark,
) -> Result<PermissionView> {
    let ledger_watermark = position.event_id.as_str();
    let binding =
        |record: &PrincipalRecord| state.principal_bindings.get(&record.principal_id).cloned();
    PermissionView::new(
        scope.clone(),
        Arc::new(compile_scope_permissions(scope, state, ledger_watermark)?),
        Arc::new(compile_typed_index(
            TypedIndexInput::new(state, ledger_watermark).with_identity_binding(&binding),
        )),
    )
    .map(|view| view.with_sequence(position.sequence))
    .map_err(|error| enforcement_unavailable(&error.to_string()))
}

/// Compiles the permission view for one metastore scope.
///
/// Securables are the scope's metastore root plus every active catalog object,
/// external location, and managed root in the replayed state. Grants and
/// ownership therefore resolve on exactly the object identities the UC routes
/// authorize against (`METASTORE`, `CATALOG`/`SCHEMA`/`TABLE`,
/// `EXTERNAL_LOCATION`, `MANAGED_ROOT`).
///
/// The typed metastore securable (`METASTORE`, `scope.metastore_id()`) is
/// always synthesized. Grants match securables by type and ID, so a catalog
/// object of another type that shares the metastore's ID is a separate
/// securable and never suppresses the metastore root. An active `METASTORE`
/// catalog-object record with the metastore's ID supplies the root's owner.
///
/// The metastore event model does not record parent linkage between securable
/// objects, so the compiled hierarchy is flat: a grant authorizes the object it
/// names, and inheritance from an ancestor is not synthesized. This is the
/// fail-closed direction — a caller is never granted more than the ledger
/// states — but it means a metastore-wide grant does not by itself imply
/// per-catalog privileges.
///
/// # Errors
///
/// Returns an error when the securable hierarchy cannot be compiled.
fn compile_scope_permissions(
    scope: &ControlPlaneScope,
    state: &MetastoreState,
    ledger_watermark: &str,
) -> Result<CompiledPermissionSet> {
    if state.grants.values().any(|grant| {
        grant.lifecycle_state == LifecycleState::Active && grant.identity_cut.is_some()
    }) {
        return Err(CatalogError::Validation {
            message: "active grants require a tenant identity permission source".into(),
        });
    }

    let mut securables: Vec<SecurableObject> = Vec::new();
    let mut metastore_owner = String::new();

    for object in state.catalog_objects.values() {
        if object.lifecycle_state != LifecycleState::Active {
            continue;
        }
        if object.object_id == scope.metastore_id()
            && object
                .object_type
                .eq_ignore_ascii_case(METASTORE_OBJECT_TYPE)
        {
            metastore_owner.clone_from(&object.owner);
            continue;
        }
        securables.push(SecurableObject::new(
            object.object_id.clone(),
            object.object_type.clone(),
            None,
            object.owner.clone(),
        ));
    }
    for table in state.table_securables.values() {
        if state
            .catalog_objects
            .get(&table.table_id)
            .is_some_and(|object| object.object_type.eq_ignore_ascii_case("TABLE"))
        {
            return Err(CatalogError::Validation {
                message: "overlapping table securable authorities require migration".into(),
            });
        }
        if !table.retired {
            securables.push(SecurableObject::new(
                table.table_id.clone(),
                "TABLE",
                None,
                "",
            ));
        }
    }
    // The metastore root is a securable even when no catalog object describes
    // it: grants are made against `scope.metastore_id()`. Without an owner of
    // record it contributes no owner row.
    securables.push(SecurableObject::new(
        scope.metastore_id().to_string(),
        METASTORE_OBJECT_TYPE,
        None,
        metastore_owner,
    ));
    for location in state.external_locations.values() {
        if location.lifecycle_state != LifecycleState::Active {
            continue;
        }
        securables.push(SecurableObject::new(
            location.location_id.clone(),
            "EXTERNAL_LOCATION",
            None,
            location.owner.clone(),
        ));
    }
    for root in state.managed_roots.values() {
        if root.lifecycle_state != LifecycleState::Active {
            continue;
        }
        securables.push(SecurableObject::new(
            root.root_id.clone(),
            "MANAGED_ROOT",
            None,
            root.owner.clone(),
        ));
    }

    // The metastore event model carries no group-membership records, so the
    // identity snapshot expands each principal to itself. Its version is
    // pinned to the ledger watermark so a compiled view is never reported as
    // fresher than the state it came from.
    let identity = IdentitySnapshot::new(ledger_watermark.to_string(), Vec::new());
    compile_permissions(PermissionCompileInput {
        metastore: state,
        identity: &identity,
        securables: &securables,
        ledger_watermark,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::authz::privileges::Privilege;
    use arco_catalog::metastore::events::{
        CatalogObjectRecord, GrantIdentityCut, GrantRecord, MetastoreMutation, PrincipalKind,
        PrincipalRecord,
    };
    use arco_catalog::metastore::ledger::bootstrap::BOOTSTRAP_RECEIPT_PATH;
    use arco_core::storage::{MemoryBackend, WritePrecondition};
    use bytes::Bytes;

    fn scope() -> ControlPlaneScope {
        ControlPlaneScope::workspace_alias("acme", "analytics").expect("scope")
    }

    #[test]
    fn losing_a_pending_position_fences_only_that_scope() {
        let pending = EnforcingScope::default();
        let entry = |n: usize| MetastoreLedgerWatermark {
            sequence: n as u64,
            event_id: format!("entry-{n}"),
        };
        for n in 1..=MAX_UNPROVEN_POSITIONS {
            pending.ask(&entry(n)).expect("room for entry");
        }
        pending.ask(&entry(1)).expect("same entry");
        assert!(pending.ask(&entry(MAX_UNPROVEN_POSITIONS + 1)).is_err());
        assert!(pending.ask(&entry(1)).is_err());
        assert!(pending.asked().is_err());
        EnforcingScope::default()
            .ask(&entry(1))
            .expect("independent scope");
    }

    fn principal(id: &str) -> PrincipalRecord {
        PrincipalRecord {
            principal_id: id.to_string(),
            name: id.to_string(),
            principal_kind: PrincipalKind::User,
            owner: "owner".to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 0,
            properties: BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn tenant_bound_receipt_fences_legacy_grants_at_an_unchanged_watermark() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "acme", "analytics").expect("scope");
        let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
        let scope = scope();
        let admin = "user_admin";
        let grant = GrantRecord {
            grant_id: "grant_admin".into(),
            object_id: scope.metastore_id().to_owned(),
            object_type: METASTORE_OBJECT_TYPE.into(),
            principal_id: admin.into(),
            privilege: "MANAGE".into(),
            owner: "owner".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 0,
            properties: BTreeMap::new(),
            identity_cut: None,
        };
        for (id, sequence, mutation) in [
            (
                "principal",
                1,
                MetastoreMutation::PrincipalUpserted(principal(admin)),
            ),
            ("grant", 2, MetastoreMutation::GrantUpserted(grant)),
        ] {
            ledger
                .append_event(&MetastoreEvent::new_scoped(&scope, id, sequence, mutation))
                .await
                .expect("event");
        }
        let warm = MetastorePermissionSource::new(backend.clone());
        let legacy = warm
            .compiled_permissions("acme", "analytics")
            .await
            .expect("view");
        assert_eq!(
            legacy
                .rows_for_principal_object_privilege(
                    admin,
                    scope.metastore_id(),
                    METASTORE_OBJECT_TYPE,
                    Privilege::Manage,
                )
                .count(),
            1
        );
        for phase in ["prepared", "events_committed", "committed"] {
            let receipt = serde_json::json!({"version": 2, "phase": phase, "indexed_identity": {}});
            storage
                .put_raw(
                    BOOTSTRAP_RECEIPT_PATH,
                    Bytes::from(receipt.to_string()),
                    WritePrecondition::None,
                )
                .await
                .expect("receipt");
            let cold = MetastorePermissionSource::new(backend.clone());
            for source in [&warm, &cold] {
                assert!(matches!(
                    source.compiled_permissions("acme", "analytics").await,
                    Err(CatalogError::PreconditionFailed { message })
                        if message == "bootstrap_tenant_identity_mismatch"
                ));
            }
        }
    }

    #[tokio::test]
    async fn late_waiter_cannot_inherit_a_receipt_check_from_before_tenant_binding() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "acme", "analytics").expect("scope");
        let source = MetastorePermissionSource::new(backend);
        let key = (("acme".into(), "analytics".into()), None);
        let leader = match source.join_refresh(&key).expect("refresh") {
            PermissionRefresh::Leader(leader) => Some(leader),
            PermissionRefresh::Waiter { .. } => None,
        }
        .expect("first request leads");
        source.mark_receipt_check(&key).expect("checking receipt");
        // The leader saw no receipt. It has not yet published its result.
        storage
            .put_raw(
                BOOTSTRAP_RECEIPT_PATH,
                Bytes::from_static(br#"{"version":2,"phase":"prepared","indexed_identity":{}}"#),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("receipt");
        let mut waiter = source.compiled_permissions("acme", "analytics");
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(leader.receiver_count(), 1);
        leader.send_replace(Some(Arc::new(CompiledPermissionSet::new(
            "",
            "",
            true,
            Vec::new(),
        ))));
        assert!(matches!(
            waiter.await,
            Err(CatalogError::PreconditionFailed { message })
                if message == "bootstrap_tenant_identity_mismatch"
        ));
    }

    #[tokio::test]
    async fn tenant_configured_source_requires_a_request_pin_even_without_a_receipt() {
        let source = MetastorePermissionSource::for_tenant_identity(
            Arc::new(MemoryBackend::new()),
            uuid::Uuid::from_u128(7),
        );
        let position = MetastoreLedgerWatermark {
            sequence: 1,
            event_id: "first".into(),
        };
        assert!(
            source
                .compiled_permissions("acme", "analytics")
                .await
                .is_err()
        );
        assert!(matches!(
            source.enforcing_authorizer(&scope(), &position).await,
            Err(CatalogError::PreconditionFailed { message }) if message.contains("pinned request")
        ));
    }

    #[tokio::test]
    async fn tenant_binding_fences_an_unpinned_proven_view_and_its_successor() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics").expect("scope");
        let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
        let position = MetastoreLedgerWatermark {
            sequence: 1,
            event_id: "first".into(),
        };
        let slot = EnforcingScope::default();
        let state = MetastoreState::empty();
        let view = compile_enforcing_view(&scope(), &state, &position).expect("view");
        *slot.proven.lock().await = Some(ProvenView {
            pin: None,
            position: position.clone(),
            projection: ProjectionCache::Legacy(Arc::new(Projection { state, view })),
        });
        slot.resolve(&scope(), &ledger, &position, None)
            .await
            .expect("legacy hit");
        storage
            .put_raw(
                BOOTSTRAP_RECEIPT_PATH,
                Bytes::from_static(br#"{"version":2,"phase":"committed","indexed_identity":{}}"#),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("receipt");
        for requested in [
            position,
            MetastoreLedgerWatermark {
                sequence: 2,
                event_id: "second".into(),
            },
        ] {
            assert!(matches!(
                slot.resolve(&scope(), &ledger, &requested, None).await,
                Err(CatalogError::PreconditionFailed { message })
                    if message == "bootstrap_tenant_identity_mismatch"
            ));
        }
    }

    #[test]
    fn metastore_grants_compile_onto_the_scope_metastore_securable() {
        let scope = scope();
        let mut state = MetastoreState::empty();
        state
            .principals
            .insert("user_admin".to_string(), principal("user_admin"));
        state.grants.insert(
            "grant_admin".to_string(),
            GrantRecord {
                grant_id: "grant_admin".to_string(),
                object_id: scope.metastore_id().to_string(),
                object_type: METASTORE_OBJECT_TYPE.to_string(),
                principal_id: "user_admin".to_string(),
                privilege: "MANAGE".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 0,
                properties: BTreeMap::new(),
                identity_cut: None,
            },
        );

        let compiled =
            compile_scope_permissions(&scope, &state, "event_007").expect("compile permissions");
        assert!(compiled.fresh);
        assert_eq!(compiled.ledger_watermark, "event_007");
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_admin",
                    scope.metastore_id(),
                    METASTORE_OBJECT_TYPE,
                    Privilege::Manage,
                )
                .count(),
            1
        );
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_reader",
                    scope.metastore_id(),
                    METASTORE_OBJECT_TYPE,
                    Privilege::Manage,
                )
                .count(),
            0,
            "an ungranted principal must compile to no metastore rows"
        );
    }

    #[test]
    fn workspace_compiler_rejects_active_tenant_identity_grants() {
        let scope = scope();
        let mut state = MetastoreState::empty();
        state
            .principals
            .insert("user_admin".to_string(), principal("user_admin"));
        state.grants.insert(
            "grant_admin".to_string(),
            GrantRecord {
                grant_id: "grant_admin".to_string(),
                object_id: scope.metastore_id().to_string(),
                object_type: METASTORE_OBJECT_TYPE.to_string(),
                principal_id: "user_admin".to_string(),
                privilege: "MANAGE".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 0,
                properties: BTreeMap::new(),
                identity_cut: Some(GrantIdentityCut {
                    tenant_id: "acme".to_string(),
                    identity_manifest_id: "manifest_005".to_string(),
                    identity_sequence: 5,
                    membership_revision: 0,
                }),
            },
        );

        assert!(matches!(
            compile_scope_permissions(&scope, &state, "event_007"),
            Err(CatalogError::Validation { .. })
        ));
    }

    #[test]
    fn deleted_grants_and_inactive_objects_do_not_compile() {
        let scope = scope();
        let mut state = MetastoreState::empty();
        state
            .principals
            .insert("user_admin".to_string(), principal("user_admin"));
        state.grants.insert(
            "grant_admin".to_string(),
            GrantRecord {
                grant_id: "grant_admin".to_string(),
                object_id: scope.metastore_id().to_string(),
                object_type: METASTORE_OBJECT_TYPE.to_string(),
                principal_id: "user_admin".to_string(),
                privilege: "MANAGE".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Deleted,
                updated_at_ms: 0,
                properties: BTreeMap::new(),
                identity_cut: None,
            },
        );
        state.catalog_objects.insert(
            "cat_dropped".to_string(),
            CatalogObjectRecord {
                object_id: "cat_dropped".to_string(),
                object_type: "CATALOG".to_string(),
                qualified_name: "dropped".to_string(),
                owner: "user_admin".to_string(),
                lifecycle_state: LifecycleState::Deleted,
                updated_at_ms: 0,
                properties: BTreeMap::new(),
            },
        );

        let compiled =
            compile_scope_permissions(&scope, &state, "event_009").expect("compile permissions");
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_admin",
                    scope.metastore_id(),
                    METASTORE_OBJECT_TYPE,
                    Privilege::Manage,
                )
                .count(),
            0,
            "a deleted grant must not compile into an enforcement row"
        );
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_admin",
                    "cat_dropped",
                    "CATALOG",
                    Privilege::Manage,
                )
                .count(),
            0,
            "a deleted securable must not compile an owner row"
        );
    }

    #[test]
    fn retired_table_overlap_with_any_generic_table_fails_closed() {
        use arco_catalog::metastore::events::TableSecurableRecord;

        let mut state = MetastoreState::empty();
        let id = "table-id".to_string();
        state.table_securables.insert(
            id.clone(),
            TableSecurableRecord {
                table_id: id.clone(),
                catalog_event_id: arco_core::EventId::generate(),
                catalog_snapshot_version: 1,
                retired: true,
            },
        );
        for lifecycle_state in [
            LifecycleState::Active,
            LifecycleState::Disabled,
            LifecycleState::Deleted,
        ] {
            state.catalog_objects.insert(
                id.clone(),
                CatalogObjectRecord {
                    object_id: id.clone(),
                    object_type: "table".into(),
                    qualified_name: "catalog.schema.table".into(),
                    owner: "owner".into(),
                    lifecycle_state,
                    updated_at_ms: 0,
                    properties: BTreeMap::new(),
                },
            );
            assert!(matches!(
                compile_scope_permissions(&scope(), &state, "event_010"),
                Err(CatalogError::Validation { message }) if message.contains("overlapping table securable")
            ));
        }
    }

    fn metastore_grant(scope: &ControlPlaneScope) -> GrantRecord {
        GrantRecord {
            grant_id: "grant_admin".to_string(),
            object_id: scope.metastore_id().to_string(),
            object_type: METASTORE_OBJECT_TYPE.to_string(),
            principal_id: "user_admin".to_string(),
            privilege: "MANAGE".to_string(),
            owner: "owner".to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 0,
            properties: BTreeMap::new(),
            identity_cut: None,
        }
    }

    fn catalog_object(object_id: &str, object_type: &str, owner: &str) -> CatalogObjectRecord {
        CatalogObjectRecord {
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            qualified_name: object_id.to_string(),
            owner: owner.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 0,
            properties: BTreeMap::new(),
        }
    }

    #[test]
    fn a_catalog_object_sharing_the_metastore_id_does_not_suppress_the_metastore_root() {
        let scope = scope();
        let mut state = MetastoreState::empty();
        state
            .principals
            .insert("user_admin".to_string(), principal("user_admin"));
        state
            .principals
            .insert("user_owner".to_string(), principal("user_owner"));
        state
            .grants
            .insert("grant_admin".to_string(), metastore_grant(&scope));
        // A catalog record whose ID collides with the metastore's ID.
        state.catalog_objects.insert(
            scope.metastore_id().to_string(),
            catalog_object(scope.metastore_id(), "CATALOG", "user_owner"),
        );

        let compiled =
            compile_scope_permissions(&scope, &state, "event_010").expect("compile permissions");
        // The metastore grant still applies to the synthesized metastore root ...
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_admin",
                    scope.metastore_id(),
                    METASTORE_OBJECT_TYPE,
                    Privilege::Manage,
                )
                .count(),
            1
        );
        // ... and does not reach the colliding catalog, which keeps its own owner row.
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_admin",
                    scope.metastore_id(),
                    "CATALOG",
                    Privilege::Manage,
                )
                .count(),
            0
        );
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_owner",
                    scope.metastore_id(),
                    "CATALOG",
                    Privilege::Manage,
                )
                .count(),
            1
        );
        assert_eq!(
            compiled
                .rows_for_principal_object_privilege(
                    "user_owner",
                    scope.metastore_id(),
                    METASTORE_OBJECT_TYPE,
                    Privilege::Manage,
                )
                .count(),
            0,
            "the catalog's owner must not own the metastore root"
        );
    }

    #[test]
    fn a_metastore_record_supplies_the_owner_of_the_single_metastore_root() {
        let scope = scope();
        let mut state = MetastoreState::empty();
        state
            .principals
            .insert("user_admin".to_string(), principal("user_admin"));
        state
            .principals
            .insert("user_owner".to_string(), principal("user_owner"));
        state
            .grants
            .insert("grant_admin".to_string(), metastore_grant(&scope));
        state.catalog_objects.insert(
            scope.metastore_id().to_string(),
            catalog_object(scope.metastore_id(), "metastore", "user_owner"),
        );

        let compiled =
            compile_scope_permissions(&scope, &state, "event_011").expect("compile permissions");
        let metastore_rows = compiled
            .rows()
            .iter()
            .filter(|row| {
                row.object_id == scope.metastore_id()
                    && row.object_type.eq_ignore_ascii_case(METASTORE_OBJECT_TYPE)
            })
            .collect::<Vec<_>>();
        // One owner row and one grant row: the root is not duplicated.
        assert_eq!(metastore_rows.len(), 2, "{metastore_rows:?}");
        assert!(
            metastore_rows
                .iter()
                .any(|row| row.source == "owner" && row.principal_id == "user_owner")
        );
        assert!(
            metastore_rows
                .iter()
                .any(|row| row.source == "grant" && row.principal_id == "user_admin")
        );
    }
}
