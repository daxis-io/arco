//! The first administrator of a metastore before its ledger protocol is active.
//!
//! [`super::bootstrap`] needs the slot-ownership protocol, which only the
//! ADR-045 cutover activates. Until then a new metastore has no principal that
//! may create a catalog, and no route can make one. This is the offline
//! operation that does. Storage credentials authorize it, and no route calls it.

use std::collections::{BTreeMap, BTreeSet};

use arco_core::ControlPlaneScope;
use arco_core::audit::DecisionAuditOutcome;
use chrono::Utc;
use ulid::Ulid;

use super::{MetastoreLedger, event_path, protocol, sequence_path};
use crate::authz::compiler::compile_scope_permissions;
use crate::authz::object_access::METASTORE_OBJECT_TYPE;
use crate::authz::privileges::Privilege;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use crate::metastore::publish::republish_governance_if_configured;
use crate::metastore::replay::MetastoreState;

const MANAGE: &str = "MANAGE";
const AUDIT_REASON: &str = "first_administrator";

fn refusal(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: message.into(),
    }
}

/// The principals that the server lets administer the metastore of `scope`, by
/// a grant or as its owner.
fn administrators(scope: &ControlPlaneScope, state: &MetastoreState) -> Result<BTreeSet<String>> {
    let watermark = state.ledger_watermark.as_deref().unwrap_or_default();
    Ok(compile_scope_permissions(scope, state, watermark)?
        .rows()
        .iter()
        .filter(|row| {
            row.object_id == scope.metastore_id()
                && row.object_type.eq_ignore_ascii_case(METASTORE_OBJECT_TYPE)
                && row.privilege.legacy_implies(Privilege::Manage)
        })
        .map(|row| row.principal_id.clone())
        .collect())
}

/// What the command has to do for a principal.
enum Decision {
    /// It is an administrator already.
    Keep,
    /// Append these to the ledger.
    Append(Vec<MetastoreMutation>),
}

fn decide(
    scope: &ControlPlaneScope,
    state: &MetastoreState,
    principal: &str,
    operator: &str,
) -> Result<Decision> {
    let administrators = administrators(scope, state)?;
    if administrators.contains(principal) {
        return Ok(Decision::Keep);
    }
    if !administrators.is_empty() {
        return Err(refusal("metastore_already_has_an_administrator"));
    }
    let now = Utc::now().timestamp_millis();
    let mut mutations = Vec::with_capacity(2);
    match state.principals.get(principal) {
        Some(existing) if existing.lifecycle_state != LifecycleState::Active => {
            return Err(refusal("principal_is_not_active"));
        }
        // The server ignores every grant to one.
        Some(existing) if existing.principal_kind == PrincipalKind::ExternalSubject => {
            return Err(refusal("principal_is_an_external_subject"));
        }
        Some(_) => {}
        None => mutations.push(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal.into(),
            name: principal.into(),
            principal_kind: PrincipalKind::User,
            owner: operator.into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: now,
            properties: BTreeMap::new(),
        })),
    }
    mutations.push(MetastoreMutation::GrantUpserted(GrantRecord {
        grant_id: format!("first-administrator-{}", Ulid::new()),
        object_id: scope.metastore_id().into(),
        object_type: METASTORE_OBJECT_TYPE.into(),
        principal_id: principal.into(),
        privilege: MANAGE.into(),
        owner: operator.into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: now,
        properties: BTreeMap::new(),
        identity_cut: None,
    }));
    Ok(Decision::Append(mutations))
}

impl MetastoreLedger {
    /// Whether a failed append is known to have left no event.
    ///
    /// The append can also fail after its event is durable, or while the write
    /// may still arrive. The audit must not call that a failure.
    async fn append_did_not_land(&self, event: &MetastoreEvent) -> bool {
        match self.read_own_event_key(&event_path(&event.event_id)).await {
            // Nothing can arrive unless the event holds its sequence.
            Ok(None) => match self.storage.get_raw(&sequence_path(event.sequence)).await {
                Ok(owner) => owner.as_ref() != event.event_id.as_bytes(),
                Err(arco_core::Error::NotFound(_)) => true,
                Err(_) => false,
            },
            // A filler at the key fences the event off.
            Ok(Some(found)) => {
                serde_json::from_slice::<MetastoreEvent>(&found).is_ok_and(|found| found != *event)
            }
            Err(_) => false,
        }
    }

    /// Makes `principal` the first administrator of this workspace's metastore:
    /// registers it if needed and grants it `MANAGE` on the metastore.
    ///
    /// Returns whether it changed the ledger. Repeating it for the same principal
    /// changes nothing there, and finishes a run that stopped after registering
    /// the principal or before publishing. It never adds a second administrator
    /// or replaces one.
    ///
    /// The storage-governance projection of a workspace that has one is
    /// published again, because the server refuses one behind the ledger. Each
    /// decision is recorded in the durable audit before it has an effect; if
    /// that fails, nothing changes. An attempt without an outcome was
    /// interrupted, or stopped on an error after which the ledger may have
    /// changed: run the command again.
    ///
    /// # Errors
    ///
    /// Refuses an invalid label, a scope whose ledger protocol is active, an
    /// indexed metastore, a metastore with another administrator, and a
    /// principal that is not active or is an external subject. A concurrent
    /// ledger write is a conflict.
    pub async fn grant_first_administrator(&self, principal: &str, operator: &str) -> Result<bool> {
        for label in [principal, operator] {
            if label.is_empty()
                || label.len() > 256
                || label != label.trim()
                || label.chars().any(char::is_control)
            {
                return Err(CatalogError::Validation {
                    message: "a principal and an operator label are required".into(),
                });
            }
        }
        if protocol::active_ledger_protocol(&self.storage)
            .await?
            .is_some()
        {
            return Err(refusal("ledger_protocol_active_use_bootstrap_metastore"));
        }
        let scope = ControlPlaneScope::workspace_alias(
            self.storage.tenant_id(),
            self.storage.workspace_id(),
        )
        .map_err(CatalogError::from)?;
        let (state, mut sequence) = self.governance_mutation_view().await?;
        let decision = decide(&scope, &state, principal, operator);
        let reason = match &decision {
            Ok(_) => AUDIT_REASON,
            Err(CatalogError::PreconditionFailed { message }) => message.as_str(),
            Err(_) => "permissions_unavailable",
        };
        let attempt = self
            .start_audit(
                &Ulid::new().to_string(),
                operator,
                reason,
                &format!("grant_first_administrator:{principal}"),
                state.ledger_watermark.as_deref(),
            )
            .await?;
        let mutations = match decision {
            Ok(Decision::Keep) => Vec::new(),
            Ok(Decision::Append(mutations)) => mutations,
            Err(error) => {
                self.finish_audit(&attempt, DecisionAuditOutcome::Failed)
                    .await?;
                return Err(error);
            }
        };
        let changed = !mutations.is_empty();
        let first_sequence = sequence;
        // The events are planned on the state read above. Another writer that
        // takes one of their sequences makes the append fail.
        for mutation in mutations {
            let event =
                MetastoreEvent::new_scoped(&scope, Ulid::new().to_string(), sequence, mutation);
            if let Err(error) = self.append_event(&event).await {
                // A run that appended anything did not simply fail: its attempt
                // stays open. The caller needs the ledger's error, also if
                // recording the outcome fails.
                if sequence == first_sequence
                    && self.append_did_not_land(&event).await
                    && let Err(audit) = self
                        .finish_audit(&attempt, DecisionAuditOutcome::Failed)
                        .await
                {
                    tracing::warn!(error = %audit, "first administrator failure was not recorded");
                }
                return Err(error);
            }
            sequence += 1;
        }
        republish_governance_if_configured(self, &self.storage).await?;
        self.finish_audit(&attempt, DecisionAuditOutcome::Committed)
            .await?;
        Ok(changed)
    }
}
