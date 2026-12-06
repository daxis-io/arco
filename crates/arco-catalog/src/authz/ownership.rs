//! Owners, bound records and the principal actor of catalog writes
//! (ADR-045 sections 4, 7.1 and 14.3).
//!
//! A write's identity is its verified caller
//! ([`WriteOptions::with_caller`](crate::write_options::WriteOptions::with_caller))
//! and the scope's format gate. Together they decide what the write records:
//!
//! | Caller | Format gate | Create | Receipts and claims | Actor |
//! |---|---|---|---|---|
//! | none | any | unowned, `would_deny` recorded | unbound | the supplied actor |
//! | principal | pre-marker | unowned | unbound | the principal |
//! | principal | active | owned by the principal | bound | the principal |
//!
//! A request with a principal is also checked against bound records on
//! replay, whatever the gate: a bound record answers only its own principal.
//!
//! Nothing here allows or denies an operation. Owners stay shadow-only in
//! release 1 (ADR-045 section 14.2): the writer records them, and no
//! authorization arm reads them yet.

use std::future::Future;
use std::sync::Arc;

use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditRecord,
    DecisionAuditScope, DurableAuditSink,
};
use arco_core::{AuthorityRoot, AuthorityScope, ReplayBinding, ScopedStorage};

use crate::error::{CatalogError, Result};
use crate::write_options::DecisionSink;

use super::enforce::CatalogCaller;
use super::formats::{
    FormatAccess, FormatGate, NewFormatPermit, PermittedBinding, load_format_gate,
    new_format_permit,
};

/// The internal reason of the `would_deny` a create without a principal
/// records (ADR-045 section 4.1).
pub const OWNERLESS_CREATE_REASON: &str = "owner_principal_missing";

/// What one catalog write records about its caller.
#[derive(Debug, Clone)]
pub(crate) struct WriteIdentity {
    principal: Option<String>,
    gate: FormatGate,
    scope: AuthorityScope,
}

impl WriteIdentity {
    /// Resolves the identity of a write into `storage`'s scope.
    ///
    /// The format gate is loaded only for a write with a caller: a write
    /// without one never writes a new format.
    ///
    /// # Errors
    ///
    /// Returns an invariant violation when the caller's scope is not the
    /// storage's scope, and the gate's error when the activation check fails
    /// closed.
    pub(crate) async fn resolve(
        storage: &ScopedStorage,
        caller: Option<&CatalogCaller>,
    ) -> Result<Self> {
        Self::resolve_with(storage.scope(), caller, || {
            load_format_gate(storage, FormatAccess::Write)
        })
        .await
    }

    /// Resolves an identity with a caller-supplied gate loader, so a
    /// long-lived authority can cache an active gate.
    pub(crate) async fn resolve_with<F, Fut>(
        scope: &AuthorityScope,
        caller: Option<&CatalogCaller>,
        load_gate: F,
    ) -> Result<Self>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<FormatGate>>,
    {
        let Some(caller) = caller else {
            return Ok(Self {
                principal: None,
                gate: FormatGate::PreMarker,
                scope: scope.clone(),
            });
        };
        validate_caller_scope(caller, scope)?;
        Ok(Self {
            principal: Some(caller.principal_id().to_string()),
            gate: load_gate().await?,
            scope: scope.clone(),
        })
    }

    /// The admitted principal, if any.
    pub(crate) fn principal(&self) -> Option<&str> {
        self.principal.as_deref()
    }

    /// The new-format permit for this write's scope: an active marker for
    /// the scope and a binary that writes format level 1.
    pub(crate) fn permit(&self) -> Option<NewFormatPermit> {
        new_format_permit(&self.gate, &self.scope)
    }

    /// Whether this write records new formats: a principal and a new-format
    /// permit for the write's scope.
    pub(crate) fn writes_new_formats(&self) -> bool {
        self.principal.is_some() && self.permit().is_some()
    }

    /// The owner a create records: the principal, after the marker only.
    pub(crate) fn owner_for_create(&self) -> Option<String> {
        if self.writes_new_formats() {
            self.principal.clone()
        } else {
            None
        }
    }

    /// The binding this request would write, used for replay admission. It
    /// exists whenever the request has a principal.
    ///
    /// # Errors
    ///
    /// Returns a validation error for an empty family or digest.
    pub(crate) fn request_binding(
        &self,
        operation_family: &str,
        request_digest: &str,
    ) -> Result<Option<ReplayBinding>> {
        self.principal
            .as_ref()
            .map(|principal| {
                ReplayBinding::new(&self.scope, principal, operation_family, request_digest)
            })
            .transpose()
            .map_err(CatalogError::from)
    }

    /// The binding a new record carries: the request binding, paired with
    /// the new-format permit for the write's scope, after the marker; none
    /// before it. Only a [`PermittedBinding`] reaches a store.
    ///
    /// # Errors
    ///
    /// Returns a validation error for an empty family or digest.
    pub(crate) fn record_binding(
        &self,
        operation_family: &str,
        request_digest: &str,
    ) -> Result<Option<PermittedBinding>> {
        let (Some(_), Some(permit)) = (&self.principal, self.permit()) else {
            return Ok(None);
        };
        self.request_binding(operation_family, request_digest)?
            .map(|binding| PermittedBinding::new(binding, &permit))
            .transpose()
    }

    /// The audit actor: the principal replaces the service actor
    /// (ADR-045 section 4.4).
    pub(crate) fn actor(&self, supplied: Option<&str>) -> String {
        self.principal
            .as_deref()
            .or(supplied)
            .unwrap_or("api")
            .to_string()
    }
}

/// The caller's scope must be the scope the write lands in.
fn validate_caller_scope(caller: &CatalogCaller, scope: &AuthorityScope) -> Result<()> {
    let request = caller.scope();
    let matches = request.tenant_id() == scope.tenant_id()
        && match scope.root() {
            AuthorityRoot::Workspace { workspace_id } => request.workspace_id() == workspace_id,
            AuthorityRoot::Metastore { metastore_id } => request.metastore_id() == metastore_id,
            _ => false,
        };
    if matches {
        Ok(())
    } else {
        Err(CatalogError::InvariantViolation {
            message: "catalog caller scope does not match the write's authority scope".into(),
        })
    }
}

/// Records the `would_deny` of a create without a principal
/// (ADR-045 section 4.1).
///
/// Release 1 keeps the object unowned and the create allowed; release 2
/// denies it. The record is class D (best effort): it goes to the decision
/// sink when the request supplied one
/// ([`crate::write_options::WriteOptions::with_decision_sink`]), and is always
/// traced.
pub(crate) async fn record_ownerless_create(
    sink: Option<&DecisionSink>,
    request_id: Option<&str>,
    scope: &AuthorityScope,
    operation: &str,
    securable: &str,
) {
    tracing::info!(
        target: "arco_catalog::authz::shadow",
        decision = "would_deny",
        reason = OWNERLESS_CREATE_REASON,
        operation,
        securable,
        request_id = request_id.unwrap_or_default(),
        "create without an admitted principal stays unowned"
    );
    let Some(sink) = sink else {
        return;
    };
    if let Err(error) =
        submit_ownerless_create(&sink.0, request_id, scope, operation, securable).await
    {
        // A storage error's text can carry a provider URL or credential, so
        // only its stable kind is logged.
        tracing::warn!(
            target: "arco_catalog::authz::shadow",
            error_kind = sink_failure_kind(&error),
            operation,
            "best-effort would_deny record was not accepted"
        );
    }
}

/// The stable kind of a decision sink failure, for logs.
const fn sink_failure_kind(error: &arco_core::Error) -> &'static str {
    match error {
        arco_core::Error::Storage { .. } => "storage",
        arco_core::Error::AuditUnavailable => "audit_unavailable",
        arco_core::Error::AuditRecordCollision => "audit_record_collision",
        _ => "other",
    }
}

async fn submit_ownerless_create(
    sink: &Arc<DurableAuditSink>,
    request_id: Option<&str>,
    scope: &AuthorityScope,
    operation: &str,
    securable: &str,
) -> arco_core::Result<()> {
    let record = DecisionAuditRecord::new(
        DecisionAuditKind::WouldDeny,
        DecisionAuditFields {
            scope: DecisionAuditScope::new(scope),
            request_id: request_id.unwrap_or_default().to_string(),
            principal: String::new(),
            securable: securable.to_string(),
            privilege: "OWNERSHIP".to_string(),
            reason: OWNERLESS_CREATE_REASON.to_string(),
            allow_via: None,
            watermark: String::new(),
            identity_cut: None,
            operation: operation.to_string(),
        },
    );
    sink.submit(DecisionAuditClass::D, &record)
        .await
        .map(|_| ())
}

/// The caller of a request on the workspace compatibility pilot
/// (`metastore == workspace`), when the request has a principal.
///
/// `principal` must be the verified subject of the request; see
/// [`CatalogCaller::new`] for the trust boundary.
#[must_use]
pub fn workspace_request_caller(
    tenant: &str,
    workspace: &str,
    principal: Option<&str>,
    client_request_id: &str,
) -> Option<CatalogCaller> {
    let principal = principal.filter(|principal| !principal.is_empty())?;
    let scope = arco_core::ControlPlaneScope::workspace_alias(tenant, workspace).ok()?;
    Some(CatalogCaller::new(principal, scope, None).with_client_request_id(client_request_id))
}

/// The caller bindings of one keyed request in `storage`'s scope, for
/// idempotency stores outside the catalog writers (ADR-045 section 7.1).
///
/// `request` is set whenever the request has a principal and is used to
/// check an existing bound record; `record` is set only once the scope's
/// format-capability marker is active and is what a new record carries.
///
/// # Errors
///
/// Returns an invariant violation for a caller of another scope, the format
/// gate's error when the activation check fails closed, and a validation
/// error for an empty family or digest.
pub async fn request_replay_bindings(
    storage: &ScopedStorage,
    caller: Option<&CatalogCaller>,
    operation_family: &str,
    request_digest: &str,
) -> Result<crate::idempotency::ReplayBindings> {
    let identity = WriteIdentity::resolve(storage, caller).await?;
    Ok(crate::idempotency::ReplayBindings {
        request: identity.request_binding(operation_family, request_digest)?,
        record: identity.record_binding(operation_family, request_digest)?,
    })
}

#[cfg(test)]
mod tests {
    use arco_core::{ControlPlaneScope, MemoryBackend};

    use super::*;
    use crate::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };

    fn caller(workspace: &str) -> CatalogCaller {
        CatalogCaller::new(
            "alice",
            ControlPlaneScope::workspace_alias("acme", workspace).expect("scope"),
            None,
        )
    }

    #[tokio::test]
    async fn bindings_follow_the_principal_and_the_marker() {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "analytics")
            .expect("storage");
        let anonymous = request_replay_bindings(&storage, None, "f", "d")
            .await
            .expect("bindings");
        assert!(anonymous.request.is_none() && anonymous.record.is_none());

        let pre_marker = request_replay_bindings(&storage, Some(&caller("analytics")), "f", "d")
            .await
            .expect("bindings");
        assert_eq!(
            pre_marker.request.as_ref().map(|b| b.principal_id.as_str()),
            Some("alice")
        );
        assert!(
            pre_marker.record.is_none(),
            "nothing is bound before the marker"
        );

        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )
        .expect("marker");
        publish_format_marker(&storage, &marker)
            .await
            .expect("publish");
        let post_marker = request_replay_bindings(&storage, Some(&caller("analytics")), "f", "d")
            .await
            .expect("bindings");
        assert_eq!(
            post_marker.record.as_ref().map(PermittedBinding::binding),
            post_marker.request.as_ref()
        );
        assert!(post_marker.record.is_some());

        assert!(matches!(
            request_replay_bindings(&storage, Some(&caller("other")), "f", "d").await,
            Err(CatalogError::InvariantViolation { .. })
        ));
    }
}
