//! The first administrator of a metastore before its ledger protocol is active.
//!
//! [`super::bootstrap`] needs the slot-ownership protocol, which only the
//! ADR-045 cutover activates. Until then a new metastore has no principal that
//! may create a catalog, and no route can make one. This is the offline
//! operation that does. Storage credentials authorize it, and no route calls it.

use std::collections::BTreeMap;

use arco_core::ControlPlaneScope;
use chrono::Utc;
use ulid::Ulid;

use super::{MetastoreLedger, protocol};
use crate::authz::object_access::METASTORE_OBJECT_TYPE;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use crate::metastore::replay::MetastoreState;

const MANAGE: &str = "MANAGE";

fn refusal(message: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: message.into(),
    }
}

/// The active principals that administer `metastore_id`.
fn administrators<'a>(
    state: &'a MetastoreState,
    metastore_id: &'a str,
) -> impl Iterator<Item = &'a str> {
    state
        .grants
        .values()
        .filter(move |grant| {
            grant.lifecycle_state == LifecycleState::Active
                && grant.object_type == METASTORE_OBJECT_TYPE
                && grant.object_id == metastore_id
                && grant.privilege == MANAGE
        })
        .map(|grant| grant.principal_id.as_str())
        .filter(|id| {
            state
                .principals
                .get(*id)
                .is_some_and(|principal| principal.lifecycle_state == LifecycleState::Active)
        })
}

impl MetastoreLedger {
    /// Makes `principal` the first administrator of this workspace's metastore:
    /// registers it if needed and grants it `MANAGE` on the metastore.
    ///
    /// Returns whether it changed anything. Repeating it for the same principal
    /// changes nothing, and finishes a run that stopped after registering the
    /// principal. It never adds a second administrator or replaces one.
    ///
    /// # Errors
    ///
    /// Refuses an invalid label, a scope whose ledger protocol is active, an
    /// indexed metastore, a metastore with another administrator, and a
    /// principal that is not active. A concurrent ledger write is a conflict.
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
        let mut administrators = administrators(&state, scope.metastore_id()).peekable();
        if administrators.peek().is_some() {
            return if administrators.any(|id| id == principal) {
                Ok(false)
            } else {
                Err(refusal("metastore_already_has_an_administrator"))
            };
        }

        let now = Utc::now().timestamp_millis();
        let mut mutations = Vec::with_capacity(2);
        match state.principals.get(principal) {
            Some(existing) if existing.lifecycle_state != LifecycleState::Active => {
                return Err(refusal("principal_is_not_active"));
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
        // Both events are planned on the state read above. Another writer that
        // takes either sequence makes the append fail.
        for mutation in mutations {
            self.append_event(&MetastoreEvent::new_scoped(
                &scope,
                Ulid::new().to_string(),
                sequence,
                mutation,
            ))
            .await?;
            sequence += 1;
        }
        Ok(true)
    }
}
