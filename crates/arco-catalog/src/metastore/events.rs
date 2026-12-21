//! Metastore event and record types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use arco_core::ControlPlaneScope;

use crate::error::{CatalogError, Result};

/// Lifecycle state shared by native metastore objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleState {
    /// Object is active and visible to authorized callers.
    Active,
    /// Object is tombstoned or deleted.
    Deleted,
    /// Object exists but cannot be used for enforcement or credential vending.
    Disabled,
}

impl LifecycleState {
    /// Returns the stable string form used in projections.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Deleted => "deleted",
            Self::Disabled => "disabled",
        }
    }
}

/// Principal family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalKind {
    /// Human user.
    User,
    /// Service principal.
    ServicePrincipal,
    /// Workload identity.
    Workload,
    /// Group principal.
    Group,
    /// External or federated subject.
    ExternalSubject,
}

impl PrincipalKind {
    /// Returns the stable string form used in projections.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::ServicePrincipal => "service_principal",
            Self::Workload => "workload",
            Self::Group => "group",
            Self::ExternalSubject => "external_subject",
        }
    }
}

/// Principal record used by the replay kernel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalRecord {
    /// Stable principal ID.
    pub principal_id: String,
    /// Lookup name or display subject.
    pub name: String,
    /// Principal family.
    pub principal_kind: PrincipalKind,
    /// Owner or administering principal.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
}

/// Admission evidence for a tenant principal grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantIdentityCut {
    /// Tenant whose principal authority was checked at grant admission.
    pub tenant_id: String,
    /// Authenticated identity manifest observed at admission.
    pub identity_manifest_id: String,
    /// Logical identity authority sequence observed at admission.
    pub identity_sequence: u64,
    /// Grantee membership revision observed at admission.
    pub membership_revision: u64,
}

/// Grant record used by the replay kernel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantRecord {
    /// Stable grant ID.
    pub grant_id: String,
    /// Stable securable object ID.
    pub object_id: String,
    /// Securable object type.
    pub object_type: String,
    /// Stable principal ID.
    pub principal_id: String,
    /// Privilege name.
    pub privilege: String,
    /// Owner or grant administrator.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
    /// Named tenant identity cut checked when this grant was admitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_cut: Option<GrantIdentityCut>,
}

/// Storage credential metadata used by the replay kernel.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageCredentialRecord {
    /// Stable credential ID.
    pub credential_id: String,
    /// Credential display name.
    pub name: String,
    /// Cloud/provider identifier.
    pub cloud: String,
    /// Owner or administering principal.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
    /// Internal reference to secret material. Never exposed in projections.
    pub secret_material_ref: Option<String>,
    /// Internal encrypted payload. Never exposed in projections.
    pub encrypted_payload: Option<String>,
}

impl std::fmt::Debug for StorageCredentialRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageCredentialRecord")
            .field("credential_id", &self.credential_id)
            .field("name", &self.name)
            .field("cloud", &self.cloud)
            .field("owner", &self.owner)
            .field("lifecycle_state", &self.lifecycle_state)
            .field("updated_at_ms", &self.updated_at_ms)
            .field(
                "secret_material_ref",
                &self
                    .secret_material_ref
                    .as_ref()
                    .map(arco_core::Redacted::new),
            )
            .field(
                "encrypted_payload",
                &self
                    .encrypted_payload
                    .as_ref()
                    .map(arco_core::Redacted::new),
            )
            .finish_non_exhaustive()
    }
}

/// External location metadata used by the replay kernel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalLocationRecord {
    /// Stable external location ID.
    pub location_id: String,
    /// External location display name.
    pub name: String,
    /// Canonical governed URL.
    pub url: String,
    /// Stable storage credential ID.
    pub credential_id: String,
    /// Owner or administering principal.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
}

/// Managed root metadata used by the replay kernel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedRootRecord {
    /// Stable managed root ID.
    pub root_id: String,
    /// Managed root display name.
    pub name: String,
    /// Workspace bound to this managed root.
    pub workspace_id: String,
    /// Canonical governed URL.
    pub url: String,
    /// Owner or administering principal.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
}

/// Workspace binding metadata used by the replay kernel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBindingRecord {
    /// Stable binding ID.
    pub binding_id: String,
    /// Workspace ID.
    pub workspace_id: String,
    /// Stable bound object ID.
    pub object_id: String,
    /// Bound object type.
    pub object_type: String,
    /// Owner or administering principal.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
}

/// Durable scope carried by a native metastore event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetastoreEventScope {
    /// Tenant/deployment boundary.
    pub tenant_id: String,
    /// Workspace execution context that produced or is reading the event.
    pub workspace_id: String,
    /// Governed catalog authority that owns the mutation.
    pub metastore_id: String,
}

impl MetastoreEventScope {
    /// Creates event scope evidence from a validated control-plane scope.
    #[must_use]
    pub fn from_control_plane_scope(scope: &ControlPlaneScope) -> Self {
        Self {
            tenant_id: scope.tenant_id().to_string(),
            workspace_id: scope.workspace_id().to_string(),
            metastore_id: scope.metastore_id().to_string(),
        }
    }
}

/// Native catalog object identity record used by metastore replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogObjectRecord {
    /// Stable object ID.
    pub object_id: String,
    /// Securable object type, for example `CATALOG`, `SCHEMA`, or `TABLE`.
    pub object_type: String,
    /// Fully qualified mutable name within the metastore.
    pub qualified_name: String,
    /// Owner or administering principal.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
    /// Last update timestamp in milliseconds since epoch.
    pub updated_at_ms: i64,
    /// Compatibility metadata. Not an enforcement model.
    pub properties: BTreeMap<String, String>,
}

/// An owner-independent TABLE securable derived from a selected catalog DDL event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSecurableRecord {
    /// Stable and non-reusable catalog table UUID.
    pub table_id: String,
    /// Selected legacy catalog event that created or dropped the table.
    pub catalog_event_id: arco_core::EventId,
    /// Selected catalog snapshot revision that witnessed the event.
    pub catalog_snapshot_version: u64,
    /// Whether this identity was permanently retired.
    pub retired: bool,
}

/// Native metastore mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MetastoreMutation {
    /// Upsert a catalog authority object by stable ID.
    CatalogObjectUpserted(CatalogObjectRecord),
    /// Register or retire a table identity without mirroring names or ownership.
    TableSecurableChanged(TableSecurableRecord),
    /// Upsert a principal by stable ID.
    PrincipalUpserted(PrincipalRecord),
    /// Bind a bootstrap principal to the post-marker identity configuration.
    PrincipalIdentityBound {
        /// Stable workspace or tenant principal ID.
        principal_id: String,
        /// Exact issuer and principal claim.
        binding: crate::authz::decision::IdentityBinding,
    },
    /// Upsert a grant by stable ID.
    GrantUpserted(GrantRecord),
    /// Occupy a prepared grant's immutable native event slot after a failed append.
    #[cfg(feature = "test-utils")]
    GrantAdmissionAborted {
        /// Grant ID whose prepared native event was abandoned.
        grant_id: String,
    },
    /// Upsert safe storage credential metadata by stable ID.
    StorageCredentialUpserted(StorageCredentialRecord),
    /// Upsert an external location by stable ID.
    ExternalLocationUpserted(ExternalLocationRecord),
    /// Upsert a managed root by stable ID.
    ManagedRootUpserted(ManagedRootRecord),
    /// Upsert a workspace binding by stable ID.
    WorkspaceBindingUpserted(WorkspaceBindingRecord),
    /// Occupy the slot of an append that failed or was abandoned before its
    /// event landed.
    ///
    /// Ledger settlement writes this no-op create-if-absent at the abandoned
    /// append's own event key, after the pending watermark covers the slot,
    /// so the original event can never land afterwards. It replays as a
    /// no-op. Binaries that predate this variant cannot replay a ledger that
    /// holds one and fail closed, so a ledger that contains one can be rolled
    /// forward but not back.
    AppendAborted,
}

/// Native metastore event envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetastoreEvent {
    /// Optional durable tenant/workspace/metastore scope.
    ///
    /// Legacy in-memory tests may omit this while compatibility call paths are
    /// being migrated. Scoped events include this field in deterministic hashes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<MetastoreEventScope>,
    /// Stable event ID.
    pub event_id: String,
    /// Monotonic replay sequence.
    pub sequence: u64,
    /// Mutation payload.
    pub mutation: MetastoreMutation,
}

impl MetastoreEvent {
    /// Creates a new metastore event.
    #[must_use]
    pub fn new(event_id: impl Into<String>, sequence: u64, mutation: MetastoreMutation) -> Self {
        Self {
            scope: None,
            event_id: event_id.into(),
            sequence,
            mutation,
        }
    }

    /// Creates a new scoped metastore event.
    #[must_use]
    pub fn new_scoped(
        scope: &ControlPlaneScope,
        event_id: impl Into<String>,
        sequence: u64,
        mutation: MetastoreMutation,
    ) -> Self {
        Self {
            scope: Some(MetastoreEventScope::from_control_plane_scope(scope)),
            event_id: event_id.into(),
            sequence,
            mutation,
        }
    }

    /// Computes a deterministic hash over canonical JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical JSON serialization fails.
    pub fn deterministic_hash(&self) -> Result<String> {
        deterministic_hash(self)
    }
}

/// Computes a stable `sha256:` hash for a serializable value.
///
/// # Errors
///
/// Returns an error if canonical JSON serialization fails.
pub fn deterministic_hash(value: &impl Serialize) -> Result<String> {
    let canonical = serde_jcs::to_string(value).map_err(|err| CatalogError::Serialization {
        message: format!("metastore canonical serialization failed: {err}"),
    })?;
    let hash = Sha256::digest(canonical.as_bytes());
    Ok(format!("sha256:{}", hex::encode(hash)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_credential_debug_redacts_record_and_event_with_ledger_roundtrip() {
        let reference = "ledger-secret-reference-sentinel";
        let payload = "ledger-encrypted-payload-sentinel";
        let record = StorageCredentialRecord {
            credential_id: "cred-1".into(),
            name: "warehouse".into(),
            cloud: "s3".into(),
            owner: "owner".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 123,
            properties: BTreeMap::new(),
            secret_material_ref: Some(reference.into()),
            encrypted_payload: Some(payload.into()),
        };
        let record_debug = format!("{record:?}");
        let event = MetastoreEvent::new(
            "event-1",
            1,
            MetastoreMutation::StorageCredentialUpserted(record),
        );
        let event_debug = format!("{event:?}");
        for (field, sentinel) in [
            ("secret_material_ref", reference),
            ("encrypted_payload", payload),
        ] {
            assert!(
                !record_debug.contains(sentinel),
                "{field} leaked from credential Debug"
            );
            assert!(
                !event_debug.contains(sentinel),
                "{field} leaked from event Debug"
            );
        }
        let ledger = serde_json::to_value(&event).expect("event JSON");
        assert_eq!(ledger["mutation"]["kind"], "storage_credential_upserted");
        assert_eq!(ledger["mutation"]["secret_material_ref"], reference);
        assert_eq!(ledger["mutation"]["encrypted_payload"], payload);
        assert_eq!(
            serde_json::from_value::<MetastoreEvent>(ledger).unwrap(),
            event
        );
    }
}
