//! Audit helpers for UC facade authz and credential decisions.

use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogResult};
use crate::state::UnityCatalogState;
use arco_catalog::StateToken;
use arco_catalog::credential_vending::{CredentialDecision, CredentialVendingDecision};
use arco_core::audit::{
    AuditAction, AuditEvent, DecisionAuditClass, DecisionAuditFields, DecisionAuditKind,
    DecisionAuditOutcome, DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission,
};
use sha2::{Digest, Sha256};

/// Authz allow reason.
pub const REASON_PERMISSIONS_ALLOW: &str = "permissions_allow";
/// Authz deny reason.
pub const REASON_PERMISSIONS_DENY: &str = "permissions_deny";
/// Credential vending allow reason.
pub const REASON_CREDENTIALS_VENDED: &str = "credentials_vended";
/// Credential vending deny reason.
pub const REASON_CREDENTIALS_DENIED: &str = "credentials_denied";

fn actor_from_ctx(ctx: &UnityCatalogRequestContext) -> String {
    ctx.user_id.as_deref().map_or_else(
        || "anonymous".to_string(),
        |id| format!("user:{}", hex::encode(Sha256::digest(id))),
    )
}

/// Hashes a denied storage URL so the audit record does not disclose it.
fn denied_resource(resource: &str) -> String {
    if resource.contains("://") {
        format!("path:{}", hex::encode(Sha256::digest(resource)))
    } else {
        resource.to_string()
    }
}

/// Emits one audit event. `event_id` replaces the generated event ID when the
/// response returns the decision's ID to the caller.
fn emit_event(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    action: AuditAction,
    resource: String,
    reason: &str,
    event_id: Option<&str>,
) {
    let Some(emitter) = state.audit_emitter.as_ref() else {
        return;
    };

    if let Ok(mut event) = AuditEvent::builder()
        .action(action)
        .actor(actor_from_ctx(ctx))
        .tenant_id(&ctx.tenant)
        .workspace_id(&ctx.workspace)
        .resource(resource)
        .decision_reason(reason)
        .request_id(&ctx.request_id)
        .try_build()
    {
        if let Some(event_id) = event_id {
            event_id.clone_into(&mut event.event_id);
        }
        emitter.emit(event);
    }
}

/// Emits an authorization allow event.
pub fn emit_permissions_allow(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    securable_type: &str,
    full_name: &str,
) {
    emit_event(
        state,
        ctx,
        AuditAction::AuthAllow,
        format!("uc_permissions:{securable_type}:{full_name}"),
        REASON_PERMISSIONS_ALLOW,
        None,
    );
}

/// Emits an authorization deny event.
pub fn emit_permissions_deny(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    securable_type: &str,
    full_name: &str,
) {
    emit_event(
        state,
        ctx,
        AuditAction::AuthDeny,
        format!("uc_permissions:{securable_type}:{full_name}"),
        REASON_PERMISSIONS_DENY,
        None,
    );
}

/// Emits the audit event for a credential vending engine decision.
///
/// The event is recorded under the decision's `audit_event_id`: the ID that
/// the credential response, or the denial message, returns to the caller.
pub(crate) fn emit_credentials_decision(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    resource: &str,
    decision: &CredentialVendingDecision,
) {
    let (action, resource) = match decision.decision {
        CredentialDecision::Allow => (AuditAction::CredVendAllow, resource.to_string()),
        CredentialDecision::Deny => (AuditAction::CredVendDeny, denied_resource(resource)),
    };
    emit_event(
        state,
        ctx,
        action,
        resource,
        &decision.reason_code,
        Some(decision.audit_event_id.as_str()),
    );
}

/// Acknowledges a privileged mint attempt before the provider can issue a session.
pub(crate) async fn admit_s3_table_read(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    watermark: &str,
    identity_cut: Option<&StateToken>,
) -> UnityCatalogResult<DecisionAuditRecord> {
    let storage = ctx.scoped_storage(state.storage.clone())?;
    let attempt = DecisionAuditRecord::new(
        DecisionAuditKind::Attempt,
        DecisionAuditFields {
            scope: DecisionAuditScope::new(storage.scope()),
            request_id: ctx.request_id.clone(),
            principal: actor_from_ctx(ctx),
            securable: format!("TABLE:{table_id}"),
            privilege: "SELECT".into(),
            reason: "s3_table_read_admitted".into(),
            allow_via: None,
            watermark: watermark.into(),
            identity_cut: identity_cut.map(|cut| cut.authority_manifest_id().to_owned()),
            operation: "uc_s3_table_read_mint".into(),
        },
    );
    if matches!(
        state
            .durable_audit
            .submit(DecisionAuditClass::A, &attempt)
            .await,
        Ok(DecisionAuditSubmission::Accepted)
    ) {
        return Ok(attempt);
    }
    Err(s3_mint_audit_unavailable(state, ctx, table_id))
}

pub(crate) fn s3_mint_audit_unavailable(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
) -> UnityCatalogError {
    emit_credentials_deny(state, ctx, table_id, "audit_unavailable");
    UnityCatalogError::ServiceUnavailable {
        message: "audit_unavailable".into(),
    }
}

/// Records a known mint outcome when the sink is available.
pub(crate) async fn record_s3_mint_outcome(
    state: &UnityCatalogState,
    attempt: &DecisionAuditRecord,
    outcome: DecisionAuditOutcome,
) -> bool {
    let acknowledged = matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            state.durable_audit.record_outcome(attempt, outcome),
        )
        .await,
        Ok(Ok(_))
    );
    if !acknowledged {
        tracing::warn!(
            attempt_id = attempt.id(),
            "S3 mint audit outcome was not acknowledged"
        );
    }
    acknowledged
}

/// Emits a credential vending deny event for a denial made before the
/// credential vending engine runs.
///
/// Such denials return no audit ID to the caller; engine decisions are
/// recorded through `emit_credentials_decision` instead.
pub fn emit_credentials_deny(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    resource: &str,
    reason: &str,
) {
    emit_event(
        state,
        ctx,
        AuditAction::CredVendDeny,
        denied_resource(resource),
        reason,
        None,
    );
}

pub(crate) fn emit_table_read_allow(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    snapshot_id: &str,
    permission_watermark: &str,
    decision: &CredentialVendingDecision,
) {
    let Some(emitter) = state.audit_emitter.as_ref() else {
        return;
    };
    if let Ok(mut event) = AuditEvent::builder()
        .action(AuditAction::AuthAllow)
        .actor(actor_from_ctx(ctx))
        .tenant_id(&ctx.tenant)
        .workspace_id(&ctx.workspace)
        .resource(format!("uc_table_read:{table_id}:{snapshot_id}"))
        .decision_reason(&decision.reason_code)
        .policy_version(permission_watermark)
        .request_id(&ctx.request_id)
        .try_build()
    {
        event.event_id.clone_from(&decision.audit_event_id);
        emitter.emit(event);
    }
}
