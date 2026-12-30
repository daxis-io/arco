//! The catalog authorizer (ADR-045 sections 1.1, 14.2 and 15.1).
//!
//! [`CatalogAuthorizer`] evaluates one request for one [`CatalogCaller`] on
//! one [`PermissionView`]. The new evaluator runs, in order:
//!
//! 1. view checks: freshness and the tenant identity cut
//!    ([`CompiledPermissionSet::admits_tenant_identity_cut`]);
//! 2. principal admission, including the identity binding;
//! 3. classification of the resolved path (visibility);
//! 4. every requirement of the operation;
//! 5. the operation's admissions (placement, source, new owner, profile).
//!
//! The decision mode chooses which result is authoritative:
//!
//! - **`Enforce`** (release 2): the new evaluator decides.
//! - **`Shadow`**: today's (legacy) decision stands unchanged. The new
//!   evaluator records `would_deny` and `would_allow`.
//! - **`Transition`** (release 1 guarded consumers): the legacy decision, or
//!   A1, an allow by the full new rule over typed grant-service rows only,
//!   once the scope has passed its binding step. The common checks (view
//!   freshness and identity cut, principal lifecycle and kind, placement and
//!   the profile allowlist) apply to both arms. Ownership and container
//!   management stay shadow-only.
//!
//! Every refusal of the new evaluator carries a status and a generic public
//! reason; the detailed reason goes only into decision records. The authorizer
//! returns records; durable delivery is the audit sink's job.
//!
//! This module is a library: no route calls it yet.

use std::future::Future;
use std::sync::Arc;

use arco_core::ControlPlaneScope;

use crate::error::Result;
use crate::state_store::StateToken;

use super::access::{
    AdmissionCheck, AdmissionFailure, CatalogOperation, ManagedPlacement, PlacementEvidence,
    Requirements, SourceEvidence, admit_managed_placement, admit_placement, admit_source,
};
use super::compiler::{CompiledPermissionSet, TypedPermissionIndex};
use super::decision::{
    AdmissionArm, AdmittedPrincipal, Basis, ChainRule, IdentityBinding, Reread, RereadOutcome,
    RereadableDecision, admit_principal, decide_with_stale_deny_reread,
};
use super::privileges::Privilege;
use super::securable::{SecurableChain, SecurableRef, SecurableType};
use super::visibility::{Refusal, RefusalStatus, ResolvedPath, VerbClass, Visibility};

/// The caller of one request (ADR-045 section 1.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogCaller {
    principal_id: String,
    scope: ControlPlaneScope,
    identity: Option<IdentityBinding>,
    request_record_id: String,
    client_request_id: Option<String>,
}

impl CatalogCaller {
    /// Keep the authenticated binding and server request ID when resolving
    /// the verified claim value to the tenant's stable principal ID.
    #[cfg(feature = "experimental-indexed-capture")]
    pub(crate) fn resolved(&self, principal: &str) -> Self {
        Self {
            principal_id: principal.to_owned(),
            ..self.clone()
        }
    }

    /// Creates a caller for a verified principal. The request record ID is
    /// server-issued here; a client-supplied request ID is kept only for
    /// correlation ([`Self::with_client_request_id`]).
    ///
    /// `identity` is the issuer and claim the principal was verified with.
    /// Without it the new evaluator cannot check a binding and denies.
    ///
    /// **Trust boundary.** The principal, the identity binding and the
    /// [`ControlPlaneScope`] MUST come from verified server context: the
    /// authenticated request and the server's configuration. They must never
    /// come from caller-controlled input, such as a request body, a header the
    /// server did not authenticate, or a path the caller chose. The adapter that
    /// authenticates the request owns that provenance; this type only carries
    /// what it was given. Principal admission, placement admission and the
    /// other admission checks compare against this scope and identity, but they
    /// cannot prove where the scope and identity came from.
    #[must_use]
    pub fn new(
        principal_id: impl Into<String>,
        scope: ControlPlaneScope,
        identity: Option<IdentityBinding>,
    ) -> Self {
        Self {
            principal_id: principal_id.into(),
            scope,
            identity,
            request_record_id: new_record_id(),
            client_request_id: None,
        }
    }

    /// Adds the client-supplied request ID, for correlation only.
    #[must_use]
    pub fn with_client_request_id(mut self, client_request_id: impl Into<String>) -> Self {
        self.client_request_id = Some(client_request_id.into());
        self
    }

    /// The verified principal ID.
    #[must_use]
    pub fn principal_id(&self) -> &str {
        &self.principal_id
    }

    /// The request scope.
    #[must_use]
    pub const fn scope(&self) -> &ControlPlaneScope {
        &self.scope
    }

    /// The issuer and claim the principal was verified with.
    #[must_use]
    pub const fn identity(&self) -> Option<&IdentityBinding> {
        self.identity.as_ref()
    }

    /// The server-issued request record ID.
    #[must_use]
    pub fn request_record_id(&self) -> &str {
        &self.request_record_id
    }

    /// The client-supplied request ID, if any.
    #[must_use]
    pub fn client_request_id(&self) -> Option<&str> {
        self.client_request_id.as_deref()
    }
}

fn new_record_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

/// The two compiled forms of one permission cut, and the scope it is for.
///
/// Object and principal IDs repeat across tenants, so the compiled forms alone
/// do not say whose they are.
#[derive(Debug, Clone)]
pub struct PermissionView {
    scope: ControlPlaneScope,
    legacy: Arc<CompiledPermissionSet>,
    typed: Arc<TypedPermissionIndex>,
    sequence: Option<u64>,
}

/// The two halves of a [`PermissionView`] come from different cuts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ViewMismatch {
    /// The ledger watermarks differ.
    #[error("permission views have different ledger watermarks")]
    Watermark,
    /// The tenant identity cuts differ.
    #[error("permission views have different tenant identity cuts")]
    IdentityCut,
    /// The freshness flags differ.
    #[error("permission views have different freshness")]
    Freshness,
}

impl PermissionView {
    /// Pairs the legacy and typed forms of one cut of `scope`.
    ///
    /// # Errors
    ///
    /// Returns an error when the two forms do not describe the same cut, so a
    /// decision never mixes two cuts.
    pub fn new(
        scope: ControlPlaneScope,
        legacy: Arc<CompiledPermissionSet>,
        typed: Arc<TypedPermissionIndex>,
    ) -> std::result::Result<Self, ViewMismatch> {
        if legacy.ledger_watermark != typed.ledger_watermark() {
            return Err(ViewMismatch::Watermark);
        }
        if legacy.tenant_identity_cut() != typed.tenant_identity_cut() {
            return Err(ViewMismatch::IdentityCut);
        }
        if legacy.fresh != typed.fresh() {
            return Err(ViewMismatch::Freshness);
        }
        Ok(Self {
            scope,
            legacy,
            typed,
            sequence: None,
        })
    }

    /// Records the ledger sequence of the watermark's event.
    #[must_use]
    pub const fn with_sequence(mut self, sequence: u64) -> Self {
        self.sequence = Some(sequence);
        self
    }

    /// The ledger sequence of the watermark's event, if the source stated it.
    #[must_use]
    pub const fn sequence(&self) -> Option<u64> {
        self.sequence
    }

    /// The tenant, workspace and metastore this view decides for.
    #[must_use]
    pub const fn scope(&self) -> &ControlPlaneScope {
        &self.scope
    }

    /// The legacy compiled form.
    #[must_use]
    pub fn legacy(&self) -> &CompiledPermissionSet {
        &self.legacy
    }

    /// The typed index.
    #[must_use]
    pub fn typed(&self) -> &TypedPermissionIndex {
        &self.typed
    }

    /// The ledger watermark of the cut.
    #[must_use]
    pub fn watermark(&self) -> &str {
        self.typed.ledger_watermark()
    }

    /// The tenant identity cut, if any.
    #[must_use]
    pub fn identity_cut(&self) -> Option<&StateToken> {
        self.typed.tenant_identity_cut()
    }
}

/// Which result is authoritative.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionMode {
    /// The new evaluator decides (release 2).
    Enforce,
    /// Today's decision stands unchanged; the new evaluator only records.
    Shadow,
    /// Release 1 at a guarded consumer: today's allow, or A1.
    ///
    /// Caller contract: select `Transition` only at a consumer that is
    /// guarded today (ADR-045 section 14.2); every other route uses `Shadow`.
    /// Set `binding_step_passed` only from the scope's recorded binding step.
    /// The mode proves neither: it trusts the caller for both.
    Transition {
        /// Whether the scope has passed its binding step. A1 applies only
        /// after it.
        binding_step_passed: bool,
    },
}

/// Inputs for the operation's admissions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdmissionInputs {
    /// A caller-supplied location and the approved governed placement it
    /// resolved to. A server-managed create refuses it.
    pub placement: Option<PlacementEvidence>,
    /// The placement the server derived for a server-managed create
    /// ([`super::access::managed_placement`]).
    pub managed_placement: Option<ManagedPlacement>,
    /// Registration source locations.
    pub source: Option<SourceEvidence>,
    /// The new owner of a transfer.
    pub new_owner: Option<String>,
    /// Whether the governed-read profile allowlist admits the request.
    pub profile_admits: Option<bool>,
}

/// Today's decision for a request, evaluated on the same cut.
pub type LegacyCheck<'a> = &'a (dyn Fn(&CompiledPermissionSet) -> bool + Send + Sync);

/// One request to authorize.
#[derive(Clone)]
pub struct AccessRequest<'a> {
    operation: CatalogOperation,
    path: ResolvedPath,
    destination: Option<ResolvedPath>,
    admissions: AdmissionInputs,
    catalog_snapshot: String,
    legacy: Option<LegacyCheck<'a>>,
}

impl std::fmt::Debug for AccessRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccessRequest")
            .field("operation", &self.operation)
            .field("path", &self.path)
            .field("destination", &self.destination)
            .field("admissions", &self.admissions)
            .field("catalog_snapshot", &self.catalog_snapshot)
            .field("legacy", &self.legacy.is_some())
            .finish()
    }
}

impl<'a> AccessRequest<'a> {
    /// Creates a request on a resolved path, at a catalog snapshot version or
    /// token.
    #[must_use]
    pub fn new(
        operation: CatalogOperation,
        path: ResolvedPath,
        catalog_snapshot: impl Into<String>,
    ) -> Self {
        Self {
            operation,
            path,
            destination: None,
            admissions: AdmissionInputs::default(),
            catalog_snapshot: catalog_snapshot.into(),
            legacy: None,
        }
    }

    /// Sets the destination path of a rename.
    #[must_use]
    pub fn with_destination(mut self, destination: ResolvedPath) -> Self {
        self.destination = Some(destination);
        self
    }

    /// Sets the admission inputs.
    #[must_use]
    pub fn with_admissions(mut self, admissions: AdmissionInputs) -> Self {
        self.admissions = admissions;
        self
    }

    /// Sets today's decision, for `Shadow` and `Transition`. Without it the
    /// legacy arm denies.
    #[must_use]
    pub fn with_legacy_check(mut self, legacy: LegacyCheck<'a>) -> Self {
        self.legacy = Some(legacy);
        self
    }

    /// The operation.
    #[must_use]
    pub const fn operation(&self) -> &CatalogOperation {
        &self.operation
    }

    /// The resolved path.
    #[must_use]
    pub const fn path(&self) -> &ResolvedPath {
        &self.path
    }
}

/// The arm that allowed a request (`allow_via`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllowVia {
    /// Today's rule.
    Legacy,
    /// A1: a typed grant-service row under the full new rule.
    Typed,
    /// The new evaluator in `Enforce`.
    V2,
}

impl AllowVia {
    /// The stable audit value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Typed => "typed",
            Self::V2 => "v2",
        }
    }
}

/// Decision record kinds (ADR-045 section 15.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    /// An allow.
    Allow,
    /// A deny.
    Deny,
    /// The new rule would deny an allowed request.
    WouldDeny,
    /// The new rule would allow a denied request.
    WouldAllow,
    /// A replay.
    Replayed,
    /// A privileged operation's write-ahead attempt.
    Attempt,
    /// A privileged operation's outcome.
    Outcome,
}

impl RecordKind {
    /// The stable audit value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::WouldDeny => "would_deny",
            Self::WouldAllow => "would_allow",
            Self::Replayed => "replayed",
            Self::Attempt => "attempt",
            Self::Outcome => "outcome",
        }
    }
}

/// One decision record (ADR-045 section 15.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionRecord {
    /// Server-issued record ID.
    pub record_id: String,
    /// The caller's server-issued request record ID.
    pub request_record_id: String,
    /// The client request ID, for correlation only.
    pub client_request_id: Option<String>,
    /// Record kind.
    pub kind: RecordKind,
    /// The principal.
    pub principal_id: String,
    /// The securable the decision is about.
    pub securable: Option<SecurableRef>,
    /// The privilege, when one requirement decided.
    pub privilege: Option<Privilege>,
    /// The internal reason. Never sent to the client.
    pub internal_reason: String,
    /// The arm that allowed, for allows.
    pub allow_via: Option<AllowVia>,
    /// The permission watermark.
    pub permission_watermark: String,
    /// The tenant identity cut.
    pub identity_cut: Option<StateToken>,
    /// The operation.
    pub operation: &'static str,
}

/// One element of the frozen chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceElement {
    /// The securable.
    pub securable: SecurableRef,
    /// Its owner of record.
    pub owner_principal_id: Option<String>,
    /// Its typed parent.
    pub parent: Option<SecurableRef>,
}

fn freeze(chain: &SecurableChain) -> Vec<EvidenceElement> {
    let mut parent: Option<SecurableRef> = None;
    chain
        .elements()
        .map(|element| {
            let frozen = EvidenceElement {
                securable: element.securable().clone(),
                owner_principal_id: element.owner_principal_id().map(str::to_string),
                parent: parent.clone(),
            };
            parent = Some(element.securable().clone());
            frozen
        })
        .collect()
}

/// What admission froze (ADR-045 section 1.1). Every durable record that
/// admission produces stores this evidence. Only the authorizer creates it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionEvidence {
    operation: CatalogOperation,
    principal_id: String,
    request_record_id: String,
    chain: Vec<EvidenceElement>,
    destination: Vec<EvidenceElement>,
    placement: Option<PlacementEvidence>,
    catalog_snapshot: String,
    permission_watermark: String,
    identity_cut: Option<StateToken>,
    allow_via: AllowVia,
}

impl AdmissionEvidence {
    /// The admitted operation.
    #[must_use]
    pub const fn operation(&self) -> &CatalogOperation {
        &self.operation
    }

    /// The admitted principal.
    #[must_use]
    pub fn principal_id(&self) -> &str {
        &self.principal_id
    }

    /// The caller's server-issued request record ID.
    #[must_use]
    pub fn request_record_id(&self) -> &str {
        &self.request_record_id
    }

    /// The resolved chain: ID, type, owner and parent of each element.
    #[must_use]
    pub fn chain(&self) -> &[EvidenceElement] {
        &self.chain
    }

    /// The destination chain of a rename.
    #[must_use]
    pub fn destination(&self) -> &[EvidenceElement] {
        &self.destination
    }

    /// The placement.
    #[must_use]
    pub const fn placement(&self) -> Option<&PlacementEvidence> {
        self.placement.as_ref()
    }

    /// The catalog snapshot version or token.
    #[must_use]
    pub fn catalog_snapshot(&self) -> &str {
        &self.catalog_snapshot
    }

    /// The permission watermark.
    #[must_use]
    pub fn permission_watermark(&self) -> &str {
        &self.permission_watermark
    }

    /// The tenant identity cut.
    #[must_use]
    pub const fn identity_cut(&self) -> Option<&StateToken> {
        self.identity_cut.as_ref()
    }

    /// The arm that allowed.
    #[must_use]
    pub const fn allow_via(&self) -> AllowVia {
        self.allow_via
    }
}

/// The authoritative result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Allowed.
    Allow(AllowVia),
    /// Refused by the new evaluator, with its status.
    Refuse(Refusal),
    /// Denied by the legacy arm: today's response stands.
    LegacyDeny,
}

/// A decision, its frozen evidence (for an allow) and its records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizationDecision {
    verdict: Verdict,
    evidence: Option<AdmissionEvidence>,
    records: Vec<DecisionRecord>,
    watermark: String,
}

impl AuthorizationDecision {
    /// The authoritative result.
    #[must_use]
    pub const fn verdict(&self) -> &Verdict {
        &self.verdict
    }

    /// Whether the request is allowed.
    #[must_use]
    pub const fn is_allowed(&self) -> bool {
        matches!(self.verdict, Verdict::Allow(_))
    }

    /// The evidence of an allow.
    #[must_use]
    pub const fn evidence(&self) -> Option<&AdmissionEvidence> {
        self.evidence.as_ref()
    }

    /// The decision records.
    #[must_use]
    pub fn records(&self) -> &[DecisionRecord] {
        &self.records
    }

    /// The watermark of the cut the decision was made on.
    #[must_use]
    pub fn watermark(&self) -> &str {
        &self.watermark
    }
}

impl RereadableDecision for AuthorizationDecision {
    fn allows(&self) -> bool {
        self.is_allowed()
    }
}

/// The result of the new evaluator.
struct NewAllow {
    chain: SecurableChain,
    destination: Option<SecurableChain>,
}

/// A new-evaluator refusal, with the privilege that decided it, if any.
struct NewRefusal {
    refusal: Refusal,
    privilege: Option<Privilege>,
}

impl From<Refusal> for NewRefusal {
    fn from(refusal: Refusal) -> Self {
        Self {
            refusal,
            privilege: None,
        }
    }
}

/// The catalog authorizer for one view.
#[derive(Debug, Clone)]
pub struct CatalogAuthorizer {
    view: PermissionView,
    mode: DecisionMode,
    requires_identity_cut: bool,
    identity_configuration: Option<IdentityBinding>,
}

impl CatalogAuthorizer {
    /// Creates an authorizer. `requires_identity_cut` is the permission
    /// source's tenant identity requirement.
    #[must_use]
    pub const fn new(
        view: PermissionView,
        mode: DecisionMode,
        requires_identity_cut: bool,
    ) -> Self {
        Self {
            view,
            mode,
            requires_identity_cut,
            identity_configuration: None,
        }
    }

    /// Sets the server's current identity configuration: the issuer and
    /// claim the server verifies callers with.
    ///
    /// A new owner must be bound to this configuration (ADR-045 section 4.3).
    /// It is passed explicitly so the check never depends on how one caller
    /// was verified. The new-owner check belongs to the new evaluator: without
    /// a configuration, the new evaluator refuses every ownership transfer.
    /// In `Enforce` that is the decision. In `Shadow` and `Transition` the
    /// legacy decision stands, and a `would_deny` record is emitted only when
    /// the legacy arm allows the transfer and the new evaluator denies it.
    #[must_use]
    pub fn with_identity_configuration(mut self, configuration: IdentityBinding) -> Self {
        self.identity_configuration = Some(configuration);
        self
    }

    /// The view.
    #[must_use]
    pub const fn view(&self) -> &PermissionView {
        &self.view
    }

    /// The decision mode.
    #[must_use]
    pub const fn mode(&self) -> DecisionMode {
        self.mode
    }

    /// The same authorizer on another view.
    #[must_use]
    pub fn with_view(&self, view: PermissionView) -> Self {
        Self {
            view,
            mode: self.mode,
            requires_identity_cut: self.requires_identity_cut,
            identity_configuration: self.identity_configuration.clone(),
        }
    }

    /// Authorizes one request on this authorizer's view.
    #[must_use]
    pub fn authorize(
        &self,
        caller: &CatalogCaller,
        request: &AccessRequest<'_>,
    ) -> AuthorizationDecision {
        let operation = request.operation.name();
        let full = self.evaluate_new(caller, request, Basis::Full);
        let mut records = Vec::new();
        let verdict = match self.mode {
            DecisionMode::Enforce => match &full {
                Ok(_) => Verdict::Allow(AllowVia::V2),
                Err(refusal) => Verdict::Refuse(refusal.refusal.clone()),
            },
            DecisionMode::Shadow | DecisionMode::Transition { .. } => {
                let typed = match self.mode {
                    DecisionMode::Transition {
                        binding_step_passed: true,
                    } => Some(self.evaluate_new(caller, request, Basis::GrantServiceOnly)),
                    _ => None,
                };
                // Shadow keeps today's decision exactly. Transition also
                // applies the common checks to the legacy arm.
                let legacy = match self.mode {
                    DecisionMode::Shadow => request
                        .legacy
                        .is_some_and(|legacy| legacy(self.view.legacy())),
                    _ => self.legacy_allows(caller, request),
                };
                if legacy {
                    if let Err(refusal) = &full {
                        records.push(self.record(caller, request, RecordKind::WouldDeny, refusal));
                    }
                    Verdict::Allow(AllowVia::Legacy)
                } else if typed.as_ref().is_some_and(std::result::Result::is_ok) {
                    Verdict::Allow(AllowVia::Typed)
                } else {
                    if full.is_ok() {
                        records.push(self.would_allow(caller, request));
                    }
                    Verdict::LegacyDeny
                }
            }
        };

        let evidence = match (&verdict, &full) {
            (Verdict::Allow(via), Ok(admitted)) => Some(self.evidence(
                caller,
                request,
                *via,
                &admitted.chain,
                admitted.destination.as_ref(),
            )),
            (Verdict::Allow(via), Err(_)) => Some(self.evidence(
                caller,
                request,
                *via,
                request.path.existing(),
                request.destination.as_ref().map(ResolvedPath::existing),
            )),
            _ => None,
        };
        let target = Some(request.path.existing().target_ref().clone());
        let primary = match (&verdict, &full) {
            (Verdict::Allow(via), _) => DecisionRecord {
                kind: RecordKind::Allow,
                allow_via: Some(*via),
                internal_reason: "allowed".to_string(),
                ..self.base_record(caller, operation, target)
            },
            (Verdict::Refuse(_), Err(refusal)) => {
                self.record(caller, request, RecordKind::Deny, refusal)
            }
            _ => DecisionRecord {
                kind: RecordKind::Deny,
                internal_reason: "legacy_deny".to_string(),
                ..self.base_record(caller, operation, target)
            },
        };
        records.insert(0, primary);

        AuthorizationDecision {
            verdict,
            evidence,
            records,
            watermark: self.view.watermark().to_string(),
        }
    }

    /// Authorizes with the single stale-deny re-read (ADR-045 section 3.5).
    ///
    /// After a deny, `load_latest` reads the latest view once, and principal
    /// admission, visibility and every requirement run again on it. A failed
    /// re-read keeps the first deny.
    pub async fn authorize_with_reread<Load, Fut>(
        &self,
        caller: &CatalogCaller,
        request: &AccessRequest<'_>,
        load_latest: Load,
    ) -> (AuthorizationDecision, RereadOutcome)
    where
        Load: FnOnce() -> Fut,
        Fut: Future<Output = Result<PermissionView>>,
    {
        let Reread {
            decision, outcome, ..
        } = decide_with_stale_deny_reread(
            self.view.clone(),
            |view| self.with_view(view.clone()).authorize(caller, request),
            load_latest,
            |view| view.watermark().to_string(),
        )
        .await;
        (decision, outcome)
    }

    fn legacy_allows(&self, caller: &CatalogCaller, request: &AccessRequest<'_>) -> bool {
        let Some(legacy) = request.legacy else {
            return false;
        };
        // Common checks on both arms (ADR-045 section 14.2): view freshness,
        // the identity cut, principal lifecycle and kind, the existing
        // placement decision and the profile allowlist. Revocation tombstones
        // are applied by both compilers. Server-managed placement evidence is
        // new, so only the new evaluator requires it: a legacy allow without
        // it stays an allow and records `would_deny`, because today's
        // decision is authoritative in release 1.
        self.scope_admits(caller, request)
            && self.view_admits(caller)
            && admit_principal(
                self.view.typed(),
                caller.principal_id(),
                AdmissionArm::Legacy,
                None,
            )
            .is_ok()
            && request
                .operation
                .requirements()
                .admissions()
                .iter()
                .filter(|check| {
                    matches!(
                        check,
                        AdmissionCheck::Placement | AdmissionCheck::ProfileAllowlist
                    )
                })
                .all(|check| {
                    self.admission(*check, request, request.path.existing(), caller.scope())
                        .is_ok()
                })
            && legacy(self.view.legacy())
    }

    /// The caller and every metastore root in the request belong to the
    /// view's scope.
    fn scope_admits(&self, caller: &CatalogCaller, request: &AccessRequest<'_>) -> bool {
        let scope = self.view.scope();
        caller.scope() == scope
            && std::iter::once(&request.path)
                .chain(request.destination.as_ref())
                .filter_map(|path| path.existing().element(SecurableType::Metastore))
                .all(|root| root.securable().id() == scope.metastore_id())
    }

    fn view_admits(&self, caller: &CatalogCaller) -> bool {
        self.view.typed().fresh()
            && self.view.legacy().fresh
            && self
                .view
                .legacy()
                .admits_tenant_identity_cut(caller.scope().tenant_id(), self.requires_identity_cut)
    }

    fn evaluate_new(
        &self,
        caller: &CatalogCaller,
        request: &AccessRequest<'_>,
        basis: Basis,
    ) -> std::result::Result<NewAllow, NewRefusal> {
        let verb = request.operation.verb().class();
        if !self.scope_admits(caller, request) {
            return Err(Refusal::uniform(verb, "permission_view_scope_mismatch", None).into());
        }
        if !self.view_admits(caller) {
            return Err(Refusal::uniform(verb, "permission_view_not_admitted", None).into());
        }
        let principal: AdmittedPrincipal = admit_principal(
            self.view.typed(),
            caller.principal_id(),
            AdmissionArm::New,
            caller.identity(),
        )
        .map_err(|denial| Refusal::uniform(verb, denial.code(), None))?;
        let rule = ChainRule::new(self.view.typed(), &principal, basis)
            .map_err(|error| Refusal::uniform(verb, error.code(), None))?;
        let visibility = Visibility::new(rule);
        let requirements: Requirements = request.operation.requirements();

        let chain = visibility.classify(&request.path, verb)?;
        if !requirements.subject_matches(&chain) {
            return Err(Refusal::uniform(
                verb,
                "subject_type_mismatch",
                Some(chain.target_ref().clone()),
            )
            .into());
        }
        let destination = if requirements.needs_destination() {
            let path = request.destination.as_ref().ok_or_else(|| {
                Refusal::uniform(VerbClass::Mutation, "destination_missing", None)
            })?;
            let destination = visibility.classify(path, VerbClass::Mutation)?;
            // A rename's destination must resolve to the securable type the
            // operation names (a schema), never a container above it.
            if Some(destination.target_type()) != requirements.destination_type() {
                return Err(Refusal::new(
                    RefusalStatus::Forbidden,
                    "destination_type_mismatch",
                    Some(destination.target_ref().clone()),
                )
                .into());
            }
            Some(destination)
        } else {
            None
        };
        if let Some(unmet) = requirements.unmet(&rule, &chain, destination.as_ref()) {
            return Err(NewRefusal {
                privilege: unmet.requirement.any_of.first().copied(),
                refusal: Refusal::new(RefusalStatus::Forbidden, unmet.reason(), unmet.securable),
            });
        }
        for check in requirements.admissions() {
            self.admission(*check, request, &chain, caller.scope())
                .map_err(|failure| {
                    Refusal::new(
                        RefusalStatus::Forbidden,
                        failure.code(),
                        Some(chain.target_ref().clone()),
                    )
                })?;
        }
        Ok(NewAllow { chain, destination })
    }

    fn base_record(
        &self,
        caller: &CatalogCaller,
        operation: &'static str,
        securable: Option<SecurableRef>,
    ) -> DecisionRecord {
        DecisionRecord {
            record_id: new_record_id(),
            request_record_id: caller.request_record_id().to_string(),
            client_request_id: caller.client_request_id().map(str::to_string),
            kind: RecordKind::Deny,
            principal_id: caller.principal_id().to_string(),
            securable,
            privilege: None,
            internal_reason: String::new(),
            allow_via: None,
            permission_watermark: self.view.watermark().to_string(),
            identity_cut: self.view.identity_cut().cloned(),
            operation,
        }
    }

    fn record(
        &self,
        caller: &CatalogCaller,
        request: &AccessRequest<'_>,
        kind: RecordKind,
        refusal: &NewRefusal,
    ) -> DecisionRecord {
        DecisionRecord {
            kind,
            privilege: refusal.privilege,
            internal_reason: refusal.refusal.internal_reason().to_string(),
            ..self.base_record(
                caller,
                request.operation.name(),
                refusal
                    .refusal
                    .decided_at()
                    .cloned()
                    .or_else(|| Some(request.path.existing().target_ref().clone())),
            )
        }
    }

    fn would_allow(&self, caller: &CatalogCaller, request: &AccessRequest<'_>) -> DecisionRecord {
        DecisionRecord {
            kind: RecordKind::WouldAllow,
            internal_reason: "new_rule_allows".to_string(),
            allow_via: Some(AllowVia::V2),
            ..self.base_record(
                caller,
                request.operation.name(),
                Some(request.path.existing().target_ref().clone()),
            )
        }
    }

    fn evidence(
        &self,
        caller: &CatalogCaller,
        request: &AccessRequest<'_>,
        allow_via: AllowVia,
        chain: &SecurableChain,
        destination: Option<&SecurableChain>,
    ) -> AdmissionEvidence {
        AdmissionEvidence {
            operation: request.operation.clone(),
            principal_id: caller.principal_id().to_string(),
            request_record_id: caller.request_record_id().to_string(),
            chain: freeze(chain),
            destination: destination.map(freeze).unwrap_or_default(),
            placement: request.admissions.placement.clone().or_else(|| {
                request
                    .admissions
                    .managed_placement
                    .as_ref()
                    .map(|managed| managed.evidence().clone())
            }),
            catalog_snapshot: request.catalog_snapshot.clone(),
            permission_watermark: self.view.watermark().to_string(),
            identity_cut: self.view.identity_cut().cloned(),
            allow_via,
        }
    }
}

impl CatalogAuthorizer {
    fn admission(
        &self,
        check: AdmissionCheck,
        request: &AccessRequest<'_>,
        subject: &SecurableChain,
        request_scope: &ControlPlaneScope,
    ) -> std::result::Result<(), AdmissionFailure> {
        let inputs = &request.admissions;
        match check {
            AdmissionCheck::ServerManagedPlacement => admit_managed_placement(
                inputs.managed_placement.as_ref(),
                inputs.placement.as_ref(),
                subject,
                match &request.operation {
                    CatalogOperation::CreateTable { table_id, .. } => table_id.as_deref(),
                    _ => None,
                },
                request_scope,
            ),
            AdmissionCheck::Placement => inputs
                .placement
                .as_ref()
                .ok_or(AdmissionFailure::PlacementMissing)
                .and_then(admit_placement),
            AdmissionCheck::Source => {
                let source = inputs
                    .source
                    .as_ref()
                    .ok_or(AdmissionFailure::SourceMissing)?;
                let placement = inputs
                    .placement
                    .as_ref()
                    .ok_or(AdmissionFailure::PlacementMissing)?;
                admit_source(source, placement)
            }
            AdmissionCheck::ActiveNewOwner => {
                let new_owner = inputs
                    .new_owner
                    .as_deref()
                    .ok_or(AdmissionFailure::NewOwnerMissing)?;
                // The new owner is checked against the server's current
                // identity configuration, never the caller's own binding.
                admit_principal(
                    self.view.typed(),
                    new_owner,
                    AdmissionArm::New,
                    self.identity_configuration.as_ref(),
                )
                .map(|_| ())
                .map_err(|_| AdmissionFailure::NewOwnerNotAdmitted)
            }
            AdmissionCheck::ProfileAllowlist => {
                if inputs.profile_admits == Some(true) {
                    Ok(())
                } else {
                    Err(AdmissionFailure::ProfileNotAdmitted)
                }
            }
        }
    }
}
