//! Caller binding of replayable records (ADR-045 section 7.1).
//!
//! A keyed request may later be replayed from a durable record: a catalog
//! receipt, an idempotency claim, a transaction record or a replay-index
//! entry. A **bound** record answers a replay only for the exact scope,
//! principal, operation family and request digest it was written for. Every
//! mismatch is an idempotency conflict, and a mismatch never discloses
//! status.
//!
//! Records written before a scope's format-capability marker carry no binding
//! (ADR-045 section 14.3). Readers decode both. A bound record can be checked
//! only against a request whose principal is known: a request without one
//! never matches a bound record.

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::{AuthorityRoot, AuthorityScope};

/// The exact authority scope a durable record is bound to: the tenant and its
/// workspace or metastore root.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BoundScope {
    /// Tenant ID.
    pub tenant_id: String,
    /// Authority root inside the tenant.
    pub root: BoundRoot,
}

/// The authority root of a [`BoundScope`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BoundRoot {
    /// A workspace authority root.
    Workspace {
        /// Workspace ID.
        #[serde(rename = "workspaceId")]
        workspace_id: String,
    },
    /// A metastore authority root.
    Metastore {
        /// Metastore ID.
        #[serde(rename = "metastoreId")]
        metastore_id: String,
    },
}

impl BoundScope {
    /// Captures a workspace or metastore authority scope.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for the tenant identity root, which
    /// holds no replayable catalog records.
    pub fn from_authority_scope(scope: &AuthorityScope) -> Result<Self> {
        let root = match scope.root() {
            AuthorityRoot::Workspace { workspace_id } => BoundRoot::Workspace {
                workspace_id: workspace_id.clone(),
            },
            AuthorityRoot::Metastore { metastore_id } => BoundRoot::Metastore {
                metastore_id: metastore_id.clone(),
            },
            AuthorityRoot::TenantIdentity => {
                return Err(Error::InvalidInput(
                    "a bound record needs a workspace or metastore authority root".into(),
                ));
            }
        };
        Ok(Self {
            tenant_id: scope.tenant_id().to_string(),
            root,
        })
    }

    /// Reconstructs and validates the authority scope.
    ///
    /// # Errors
    ///
    /// Returns an error when a persisted identifier is invalid.
    pub fn authority_scope(&self) -> Result<AuthorityScope> {
        match &self.root {
            BoundRoot::Workspace { workspace_id } => {
                AuthorityScope::workspace(&self.tenant_id, workspace_id)
            }
            BoundRoot::Metastore { metastore_id } => {
                AuthorityScope::metastore(&self.tenant_id, metastore_id)
            }
        }
    }

    /// Whether this is exactly `scope`.
    #[must_use]
    pub fn is(&self, scope: &AuthorityScope) -> bool {
        Self::from_authority_scope(scope).is_ok_and(|other| &other == self)
    }
}

/// The binding of one replayable record (ADR-045 section 7.1).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplayBinding {
    /// The exact scope the record was written in.
    pub scope: BoundScope,
    /// The admitted principal that wrote the record.
    pub principal_id: String,
    /// The operation family of the request.
    pub operation_family: String,
    /// The store's request digest.
    pub request_digest: String,
}

/// Why a replay does not match a bound record. Every reason is reported to the
/// caller as the same idempotency conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReplayBindingMismatch {
    /// The replay comes from another scope.
    #[error("replay scope does not match the bound record")]
    Scope,
    /// The replay has no principal, or another principal.
    #[error("replay principal does not match the bound record")]
    Principal,
    /// The replay is another operation family.
    #[error("replay operation family does not match the bound record")]
    OperationFamily,
    /// The replay carries another request.
    #[error("replay request digest does not match the bound record")]
    RequestDigest,
}

impl ReplayBindingMismatch {
    /// The public error code of every replay-binding mismatch.
    pub const CODE: &'static str = "idempotency_conflict";
}

impl ReplayBinding {
    /// Binds a record to a scope, principal, operation family and digest.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] for the tenant identity root or for an
    /// empty principal, family or digest.
    pub fn new(
        scope: &AuthorityScope,
        principal_id: impl Into<String>,
        operation_family: impl Into<String>,
        request_digest: impl Into<String>,
    ) -> Result<Self> {
        let binding = Self {
            scope: BoundScope::from_authority_scope(scope)?,
            principal_id: principal_id.into(),
            operation_family: operation_family.into(),
            request_digest: request_digest.into(),
        };
        binding.validate()?;
        Ok(binding)
    }

    /// Validates a decoded binding.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when a field is empty or the scope is
    /// invalid.
    pub fn validate(&self) -> Result<()> {
        self.scope.authority_scope()?;
        if self.principal_id.is_empty()
            || self.operation_family.is_empty()
            || self.request_digest.is_empty()
        {
            return Err(Error::InvalidInput(
                "a replay binding needs a principal, an operation family and a digest".into(),
            ));
        }
        Ok(())
    }

    /// Checks a replay against this bound record.
    ///
    /// `request` is the binding the replaying request would write: `None` when
    /// the request has no principal. A request without a principal never
    /// matches a bound record.
    ///
    /// # Errors
    ///
    /// Returns the first mismatch, checked in the order scope, principal,
    /// operation family, request digest. Callers report every mismatch as
    /// [`ReplayBindingMismatch::CODE`].
    pub fn admits(&self, request: Option<&Self>) -> std::result::Result<(), ReplayBindingMismatch> {
        let Some(request) = request else {
            return Err(ReplayBindingMismatch::Principal);
        };
        if self.scope != request.scope {
            return Err(ReplayBindingMismatch::Scope);
        }
        if self.principal_id != request.principal_id {
            return Err(ReplayBindingMismatch::Principal);
        }
        if self.operation_family != request.operation_family {
            return Err(ReplayBindingMismatch::OperationFamily);
        }
        if self.request_digest != request.request_digest {
            return Err(ReplayBindingMismatch::RequestDigest);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding(principal: &str) -> ReplayBinding {
        ReplayBinding::new(
            &AuthorityScope::workspace("acme", "analytics").expect("scope"),
            principal,
            "create_catalog",
            "digest",
        )
        .expect("binding")
    }

    #[test]
    fn binding_round_trips_with_a_stable_camel_case_encoding() {
        let value = serde_json::to_value(binding("alice")).expect("encode");
        assert_eq!(
            value,
            serde_json::json!({
                "scope": {
                    "tenantId": "acme",
                    "root": {"kind": "workspace", "workspaceId": "analytics"}
                },
                "principalId": "alice",
                "operationFamily": "create_catalog",
                "requestDigest": "digest"
            })
        );
        let decoded: ReplayBinding = serde_json::from_value(value).expect("decode");
        assert_eq!(decoded, binding("alice"));
    }

    #[test]
    fn a_replay_matches_only_the_exact_binding() {
        let bound = binding("alice");
        assert_eq!(bound.admits(Some(&binding("alice"))), Ok(()));
        assert_eq!(
            bound.admits(Some(&binding("bob"))),
            Err(ReplayBindingMismatch::Principal)
        );
        assert_eq!(bound.admits(None), Err(ReplayBindingMismatch::Principal));

        let other_scope = ReplayBinding::new(
            &AuthorityScope::metastore("acme", "analytics").expect("scope"),
            "alice",
            "create_catalog",
            "digest",
        )
        .expect("binding");
        assert_eq!(
            bound.admits(Some(&other_scope)),
            Err(ReplayBindingMismatch::Scope)
        );

        let mut other_family = binding("alice");
        other_family.operation_family = "create_schema".into();
        assert_eq!(
            bound.admits(Some(&other_family)),
            Err(ReplayBindingMismatch::OperationFamily)
        );

        let mut other_digest = binding("alice");
        other_digest.request_digest = "other".into();
        assert_eq!(
            bound.admits(Some(&other_digest)),
            Err(ReplayBindingMismatch::RequestDigest)
        );
        assert_eq!(ReplayBindingMismatch::CODE, "idempotency_conflict");
    }

    #[test]
    fn bindings_refuse_the_identity_root_and_empty_fields() {
        let identity = AuthorityScope::tenant_identity("acme").expect("scope");
        assert!(ReplayBinding::new(&identity, "alice", "f", "d").is_err());
        let workspace = AuthorityScope::workspace("acme", "analytics").expect("scope");
        assert!(ReplayBinding::new(&workspace, "", "f", "d").is_err());
        assert!(ReplayBinding::new(&workspace, "alice", "", "d").is_err());
        assert!(ReplayBinding::new(&workspace, "alice", "f", "").is_err());
    }

    /// A transaction claim exactly as written before ADR-045 P2.
    const PRE_P2_CLAIM: &str = r#"{"txId":"01HX","kind":"catalog_ddl","requestId":"r","idempotencyKey":"k","requestHash":"h","createdAt":"2026-11-01T00:00:00Z"}"#;

    #[test]
    fn pre_p2_transaction_claims_decode_unbound_and_keep_their_shape() {
        let claim: crate::ControlPlaneIdempotencyRecord =
            serde_json::from_str(PRE_P2_CLAIM).expect("decode");
        assert_eq!(claim.binding, None);
        assert_eq!(
            serde_json::to_value(&claim).expect("encode"),
            serde_json::from_str::<serde_json::Value>(PRE_P2_CLAIM).expect("fixture")
        );
    }

    #[test]
    fn bound_transaction_claims_round_trip() {
        let mut value: serde_json::Value = serde_json::from_str(PRE_P2_CLAIM).expect("fixture");
        value["binding"] = serde_json::to_value(binding("alice")).expect("binding");
        let claim: crate::ControlPlaneIdempotencyRecord =
            serde_json::from_value(value.clone()).expect("decode");
        assert_eq!(claim.binding, Some(binding("alice")));
        assert_eq!(serde_json::to_value(&claim).expect("encode"), value);
    }

    #[test]
    fn decoding_refuses_unknown_fields() {
        let mut value = serde_json::to_value(binding("alice")).expect("encode");
        value["extra"] = serde_json::json!(true);
        assert!(serde_json::from_value::<ReplayBinding>(value).is_err());
    }
}
