//! Authorization decision evaluation.
//!
//! [`AuthzDecision::evaluate`] is the legacy-arm decision over a
//! [`CompiledPermissionSet`]. The V2 building blocks are principal admission
//! ([`admit_principal`]), the chain rule ([`ChainRule`], ADR-045 section 3.5)
//! and the single stale-deny re-read ([`decide_with_stale_deny_reread`]).

use std::future::Future;

use super::compiler::{
    CompiledPermissionRow, CompiledPermissionSet, GrantProvenance, TypedPermissionIndex, ViewId,
};
use super::privileges::{Privilege, PrivilegeClass};
use super::securable::{ChainElement, SecurableChain, SecurableRef, SecurableType};
use crate::error::Result;
use crate::metastore::events::{LifecycleState, PrincipalKind};
use crate::metrics;

/// Authorization outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionOutcome {
    /// Request is allowed.
    Allow,
    /// Request is denied.
    Deny,
}

/// Authorization request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzRequest {
    /// Stable principal ID.
    pub principal_id: String,
    /// Stable object ID.
    pub object_id: String,
    /// Object type.
    pub object_type: String,
    /// Requested privilege.
    pub privilege: Privilege,
    /// Request ID for audit correlation.
    pub request_id: String,
}

impl AuthzRequest {
    /// Creates an authorization request.
    #[must_use]
    pub fn new(
        principal_id: impl Into<String>,
        object_id: impl Into<String>,
        object_type: impl Into<String>,
        privilege: Privilege,
    ) -> Self {
        Self {
            principal_id: principal_id.into(),
            object_id: object_id.into(),
            object_type: object_type.into(),
            privilege,
            request_id: String::new(),
        }
    }

    /// Sets the request ID.
    #[must_use]
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = request_id.into();
        self
    }
}

/// Explainable evidence used by an authorization decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthzEvidence {
    /// Grant IDs that contributed to the decision.
    pub grant_ids: Vec<String>,
    /// Source object IDs that contributed to the decision.
    pub source_object_ids: Vec<String>,
    /// Source principals that contributed to the decision.
    pub source_principal_ids: Vec<String>,
}

/// Authorization decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzDecision {
    /// Decision outcome.
    pub outcome: DecisionOutcome,
    /// Stable safe reason code.
    pub reason_code: String,
    /// Safe human-readable reason.
    pub reason_message_safe: String,
    /// Evidence allowed in explain-access output.
    pub evidence: AuthzEvidence,
    /// Group snapshot version used by the compiled view.
    pub group_snapshot_version: Option<String>,
}

struct LegacyDenial {
    code: &'static str,
    message: &'static str,
}

impl AuthzDecision {
    /// Returns the legacy denial code or `None` on allow. For enforcement
    /// without explain output, stop at the first match and skip evidence.
    #[must_use]
    pub fn denial_reason(
        request: &AuthzRequest,
        compiled: &CompiledPermissionSet,
    ) -> Option<&'static str> {
        Self::matching_rows(request, compiled)
            .err()
            .map(|denial| denial.code)
    }

    // A successful iterator must contain at least one grant. Peeking keeps
    // that first grant available for callers collecting explain evidence.
    fn matching_rows<'a>(
        request: &'a AuthzRequest,
        compiled: &'a CompiledPermissionSet,
    ) -> std::result::Result<impl Iterator<Item = &'a CompiledPermissionRow>, LegacyDenial> {
        if !compiled.fresh {
            return Err(LegacyDenial {
                code: "stale_projection",
                message: "compiled permissions are stale or unavailable",
            });
        }
        if !known_object_type(&request.object_type) {
            return Err(LegacyDenial {
                code: "unknown_object_type",
                message: "object type is not supported",
            });
        }

        let (candidates, rows) = compiled.matching_candidates(
            &request.principal_id,
            &request.object_id,
            &request.object_type,
            request.privilege,
        );
        metrics::record_authz_index_candidate_rows(candidates);
        let mut matches = rows.peekable();
        if matches.peek().is_none() {
            return Err(LegacyDenial {
                code: "absence_of_allow",
                message: "no compiled allow matched the request",
            });
        }
        Ok(matches)
    }

    /// Evaluates an authorization request against a compiled permission set.
    #[must_use]
    pub fn evaluate(request: &AuthzRequest, compiled: &CompiledPermissionSet) -> Self {
        let matching_rows = match Self::matching_rows(request, compiled) {
            Ok(rows) => rows,
            Err(denial) => return deny(denial.code, denial.message, compiled),
        };

        let mut evidence = AuthzEvidence::default();
        for row in matching_rows {
            if let Some(grant_id) = &row.source_grant_id {
                evidence.grant_ids.push(grant_id.clone());
            }
            evidence
                .source_object_ids
                .push(row.source_object_id.clone());
            evidence
                .source_principal_ids
                .push(row.source_principal_id.clone());
        }
        evidence.grant_ids.sort();
        evidence.grant_ids.dedup();
        evidence.source_object_ids.sort();
        evidence.source_object_ids.dedup();
        evidence.source_principal_ids.sort();
        evidence.source_principal_ids.dedup();

        Self {
            outcome: DecisionOutcome::Allow,
            reason_code: "direct_or_inherited_grant".to_string(),
            reason_message_safe: "compiled allow matched the request".to_string(),
            evidence,
            group_snapshot_version: Some(compiled.group_snapshot_version.clone()),
        }
    }
}

fn deny(reason_code: &str, message: &str, compiled: &CompiledPermissionSet) -> AuthzDecision {
    AuthzDecision {
        outcome: DecisionOutcome::Deny,
        reason_code: reason_code.to_string(),
        reason_message_safe: message.to_string(),
        evidence: AuthzEvidence::default(),
        group_snapshot_version: Some(compiled.group_snapshot_version.clone()),
    }
}

fn known_object_type(object_type: &str) -> bool {
    SecurableType::parse(object_type).is_some()
}

/// The issuer and principal claim a principal was provisioned under
/// (ADR-045 section 6.1). The server's identity configuration is compared
/// against it on the new arm.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct IdentityBinding {
    /// Token issuer.
    pub issuer: String,
    /// Token claim that carries the principal ID.
    pub principal_claim: String,
}

impl IdentityBinding {
    /// Creates a binding.
    #[must_use]
    pub fn new(issuer: impl Into<String>, principal_claim: impl Into<String>) -> Self {
        Self {
            issuer: issuer.into(),
            principal_claim: principal_claim.into(),
        }
    }
}

/// Which evaluator admits the principal (ADR-045 section 1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionArm {
    /// The release 1 legacy arm: admits principals as today, without a
    /// binding.
    Legacy,
    /// The new evaluator: also requires an eligible caller kind and a binding
    /// that matches the server's identity configuration.
    New,
}

/// Why principal admission failed. The reasons are internal (audit only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PrincipalDenial {
    /// No principal record exists.
    #[error("principal_unknown")]
    Unknown,
    /// The principal is not `Active`.
    #[error("principal_not_active")]
    NotActive,
    /// The principal's kind cannot be a caller on this arm.
    #[error("principal_kind_not_eligible")]
    KindNotEligible,
    /// The principal has no identity binding.
    #[error("principal_identity_unbound")]
    IdentityUnbound,
    /// The principal's binding does not match the identity configuration.
    #[error("principal_identity_binding_mismatch")]
    IdentityBindingMismatch,
}

impl PrincipalDenial {
    /// The stable internal reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Unknown => "principal_unknown",
            Self::NotActive => "principal_not_active",
            Self::KindNotEligible => "principal_kind_not_eligible",
            Self::IdentityUnbound => "principal_identity_unbound",
            Self::IdentityBindingMismatch => "principal_identity_binding_mismatch",
        }
    }
}

/// A principal that passed admission on one view. Ownership, grants and
/// replay confer nothing without it (ADR-045 section 3.1).
///
/// The value is bound to the arm that admitted it and to the exact view
/// ([`ViewId`]) and watermark it was admitted on. Only [`admit_principal`]
/// creates one, and [`ChainRule::new`] refuses it for any other view, or for
/// V2 evaluation when the legacy arm admitted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedPrincipal {
    principal_id: String,
    kind: PrincipalKind,
    arm: AdmissionArm,
    view_id: ViewId,
    watermark: String,
}

impl AdmittedPrincipal {
    /// The admitted principal ID.
    #[must_use]
    pub fn principal_id(&self) -> &str {
        &self.principal_id
    }

    /// The principal's kind.
    #[must_use]
    pub const fn kind(&self) -> PrincipalKind {
        self.kind
    }

    /// The arm that admitted the principal.
    #[must_use]
    pub const fn arm(&self) -> AdmissionArm {
        self.arm
    }

    /// The ledger watermark of the view that admitted the principal.
    #[must_use]
    pub fn watermark(&self) -> &str {
        &self.watermark
    }

    /// The identity of the view that admitted the principal.
    #[must_use]
    pub const fn view_id(&self) -> ViewId {
        self.view_id
    }
}

/// Admits a principal on one view (ADR-045 sections 1.1 and 6.1).
///
/// Both arms require a known, `Active` principal. The legacy arm excludes
/// external subjects, as today's compiler does. The new arm admits only users,
/// service principals and workloads, and requires a binding equal to
/// `configured`, the issuer and claim the server verified the caller with.
/// Without a configuration the new arm cannot check a binding and denies.
///
/// # Errors
///
/// Returns the internal denial reason.
pub fn admit_principal(
    index: &TypedPermissionIndex,
    principal_id: &str,
    arm: AdmissionArm,
    configured: Option<&IdentityBinding>,
) -> std::result::Result<AdmittedPrincipal, PrincipalDenial> {
    let principal = index
        .principal(principal_id)
        .ok_or(PrincipalDenial::Unknown)?;
    if principal.lifecycle_state != LifecycleState::Active {
        return Err(PrincipalDenial::NotActive);
    }
    let eligible = match arm {
        AdmissionArm::Legacy => !matches!(principal.kind, PrincipalKind::ExternalSubject),
        AdmissionArm::New => matches!(
            principal.kind,
            PrincipalKind::User | PrincipalKind::ServicePrincipal | PrincipalKind::Workload
        ),
    };
    if !eligible {
        return Err(PrincipalDenial::KindNotEligible);
    }
    if arm == AdmissionArm::New {
        let bound = principal
            .identity_binding
            .as_ref()
            .ok_or(PrincipalDenial::IdentityUnbound)?;
        if configured != Some(bound) {
            return Err(PrincipalDenial::IdentityBindingMismatch);
        }
    }
    Ok(AdmittedPrincipal {
        principal_id: principal.principal_id.clone(),
        kind: principal.kind,
        arm,
        view_id: index.view_id(),
        watermark: index.ledger_watermark().to_string(),
    })
}

/// Which grounds the chain rule may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Basis {
    /// Ownership and every typed grant row: the full V2 rule.
    Full,
    /// Only typed rows with grant-service provenance, and no ownership: A1 in
    /// release 1 (ADR-045 section 14.2). Ownership and container management
    /// stay shadow-only in release 1.
    GrantServiceOnly,
}

impl Basis {
    const fn counts_ownership(self) -> bool {
        matches!(self, Self::Full)
    }

    const fn counts(self, provenance: GrantProvenance) -> bool {
        match self {
            Self::Full => true,
            Self::GrantServiceOnly => matches!(provenance, GrantProvenance::GrantService),
        }
    }
}

/// How an admitted caller holds a privilege.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldVia {
    /// The caller owns the target.
    Ownership {
        /// The owned target.
        on: SecurableRef,
    },
    /// The caller owns a container of the target, which confers management
    /// only.
    ContainerOwnership {
        /// The owned container.
        on: SecurableRef,
    },
    /// A grant on an element of the target's chain.
    Grant {
        /// Grant ID.
        grant_id: String,
        /// The chain element the grant names.
        on: SecurableRef,
        /// The row's provenance.
        provenance: GrantProvenance,
    },
}

/// The V2 decision rule (ADR-045 section 3.5).
///
/// An admitted caller holds `p` on `s` when, for some element `e` of `s`'s
/// typed chain, either the caller owns `e` and `p` follows from ownership
/// (section 3.4), or a grant on `e` applies to `s` and implies `p`. Every
/// check uses one view.
#[derive(Debug, Clone, Copy)]
pub struct ChainRule<'a> {
    index: &'a TypedPermissionIndex,
    principal: &'a AdmittedPrincipal,
    basis: Basis,
}

/// Why [`ChainRule::new`] refused an admitted principal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ChainRuleError {
    /// The legacy arm admitted the principal, but the chain rule is the V2
    /// rule, which requires new-arm admission and its identity binding.
    #[error("principal_not_admitted_on_new_arm")]
    LegacyAdmission,
    /// The principal was admitted on another view or cut.
    #[error("principal_admitted_on_another_view")]
    ViewMismatch,
}

impl ChainRuleError {
    /// The stable internal reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::LegacyAdmission => "principal_not_admitted_on_new_arm",
            Self::ViewMismatch => "principal_admitted_on_another_view",
        }
    }
}

impl<'a> ChainRule<'a> {
    /// Creates the rule for one admitted caller on one view.
    ///
    /// # Errors
    ///
    /// Refuses a principal admitted on the legacy arm, for every basis, and a
    /// principal admitted on any view other than `index`.
    pub fn new(
        index: &'a TypedPermissionIndex,
        principal: &'a AdmittedPrincipal,
        basis: Basis,
    ) -> std::result::Result<Self, ChainRuleError> {
        if principal.arm != AdmissionArm::New {
            return Err(ChainRuleError::LegacyAdmission);
        }
        if principal.view_id != index.view_id() || principal.watermark != index.ledger_watermark() {
            return Err(ChainRuleError::ViewMismatch);
        }
        Ok(Self {
            index,
            principal,
            basis,
        })
    }

    /// The view.
    #[must_use]
    pub const fn index(&self) -> &'a TypedPermissionIndex {
        self.index
    }

    /// The admitted caller.
    #[must_use]
    pub const fn principal(&self) -> &'a AdmittedPrincipal {
        self.principal
    }

    /// The grounds the rule uses.
    #[must_use]
    pub const fn basis(&self) -> Basis {
        self.basis
    }

    /// Whether the caller holds `privilege` on the target of `chain`.
    #[must_use]
    pub fn holds(&self, chain: &SecurableChain, privilege: Privilege) -> Option<HeldVia> {
        self.walk(
            chain.elements(),
            Some(chain.target_ref()),
            chain.target_type(),
            privilege,
        )
    }

    /// Whether the caller holds `privilege` on every present and future
    /// securable of `kind` below the target of `chain` that has no grant or
    /// owner of its own. Only grants and ownership on `chain` count.
    #[must_use]
    pub fn holds_beneath(
        &self,
        chain: &SecurableChain,
        kind: SecurableType,
        privilege: Privilege,
    ) -> Option<HeldVia> {
        let below = match (
            chain.target_type().hierarchy_depth(),
            kind.hierarchy_depth(),
        ) {
            (Some(at), Some(beneath)) => at < beneath,
            _ => false,
        };
        if !below {
            return None;
        }
        self.walk(chain.elements(), None, kind, privilege)
    }

    /// Whether the caller holds `privilege` at `level` of `chain`: on the
    /// chain's element of that type when it has one, and otherwise on every
    /// unnamed securable of that type below the chain's target
    /// ([`Self::holds_beneath`]).
    #[must_use]
    pub fn holds_at(
        &self,
        chain: &SecurableChain,
        level: SecurableType,
        privilege: Privilege,
    ) -> Option<HeldVia> {
        chain.prefix_through(level).map_or_else(
            || self.holds_beneath(chain, level, privilege),
            |prefix| self.holds(&prefix, privilege),
        )
    }

    fn walk<'e>(
        &self,
        elements: impl Iterator<Item = &'e ChainElement>,
        target: Option<&SecurableRef>,
        target_type: SecurableType,
        privilege: Privilege,
    ) -> Option<HeldVia> {
        if !privilege.targets(target_type) {
            return None;
        }
        let principal_id = self.principal.principal_id();
        for element in elements {
            let on = element.securable();
            if self.basis.counts_ownership() && element.owner_principal_id() == Some(principal_id) {
                if target == Some(on) {
                    // An owner holds every privilege that applies to its object,
                    // except storage privileges on storage securables.
                    if privilege.class() != Some(PrivilegeClass::Storage) {
                        return Some(HeldVia::Ownership { on: on.clone() });
                    }
                } else if Privilege::Manage.implies(privilege)
                    && Privilege::Manage.targets(target_type)
                {
                    // A container's owner holds MANAGE on its descendants.
                    return Some(HeldVia::ContainerOwnership { on: on.clone() });
                }
            }
            for grant in self.index.grants_on(principal_id, on) {
                if self.basis.counts(grant.provenance)
                    && grant.privilege.applies(on.securable_type(), target_type)
                    && grant.privilege.implies(privilege)
                {
                    return Some(HeldVia::Grant {
                        grant_id: grant.grant_id.clone(),
                        on: on.clone(),
                        provenance: grant.provenance,
                    });
                }
            }
        }
        None
    }
}

/// A decision that the stale-deny re-read can inspect.
pub trait RereadableDecision {
    /// Whether the decision allows the request.
    fn allows(&self) -> bool;
}

/// Whether the single stale-deny re-read ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RereadOutcome {
    /// The first view allowed; no re-read was needed.
    NotNeeded,
    /// The first view denied, the latest view was read, and the decision was
    /// made again on it.
    Reread {
        /// The watermark of the denying view.
        denied_at: String,
    },
    /// The first view denied and the latest view could not be read, so the
    /// first deny stands.
    Failed,
}

/// The decision of [`decide_with_stale_deny_reread`] and the view it was made
/// on.
#[derive(Debug, Clone)]
pub struct Reread<V, D> {
    /// The view the decision was made on.
    pub view: V,
    /// The decision.
    pub decision: D,
    /// Whether the re-read ran.
    pub outcome: RereadOutcome,
}

/// Decides once, and after a deny re-reads the latest view once and decides
/// again (ADR-045 section 3.5, D10).
///
/// `decide` must run *every* check on the view it is given: principal
/// admission, visibility and every requirement. Because it sees one view, the
/// two cuts are never mixed. A failed re-read keeps the first deny.
pub async fn decide_with_stale_deny_reread<V, D, Decide, Load, Fut>(
    view: V,
    decide: Decide,
    load_latest: Load,
    watermark: impl Fn(&V) -> String,
) -> Reread<V, D>
where
    D: RereadableDecision,
    Decide: Fn(&V) -> D,
    Load: FnOnce() -> Fut,
    Fut: Future<Output = Result<V>>,
{
    let decision = decide(&view);
    if decision.allows() {
        return Reread {
            view,
            decision,
            outcome: RereadOutcome::NotNeeded,
        };
    }
    match load_latest().await {
        Ok(latest) => {
            let denied_at = watermark(&view);
            let decision = decide(&latest);
            Reread {
                view: latest,
                decision,
                outcome: RereadOutcome::Reread { denied_at },
            }
        }
        Err(_) => Reread {
            view,
            decision,
            outcome: RereadOutcome::Failed,
        },
    }
}
