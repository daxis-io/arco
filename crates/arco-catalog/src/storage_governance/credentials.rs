//! Storage credential metadata.

use arco_core::Redacted;

use serde::{Deserialize, Serialize};

use crate::metastore::events::LifecycleState;

/// Tenant-visible storage credential metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageCredentialMetadata {
    /// Stable credential ID.
    pub credential_id: String,
    /// Credential name.
    pub name: String,
    /// Cloud provider.
    pub cloud: String,
    /// Owner principal ID.
    pub owner: String,
    /// Lifecycle state.
    pub lifecycle_state: LifecycleState,
}

impl StorageCredentialMetadata {
    /// Creates active storage credential metadata.
    #[must_use]
    pub fn new(
        credential_id: impl Into<String>,
        name: impl Into<String>,
        cloud: impl Into<String>,
        owner: impl Into<String>,
    ) -> Self {
        Self {
            credential_id: credential_id.into(),
            name: name.into(),
            cloud: cloud.into(),
            owner: owner.into(),
            lifecycle_state: LifecycleState::Active,
        }
    }
}

/// Internal storage credential secret material.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CredentialSecret {
    secret_material_ref: Redacted<String>,
    encrypted_payload: Redacted<String>,
}

impl CredentialSecret {
    /// Creates internal credential secret material.
    #[must_use]
    pub fn new(
        secret_material_ref: impl Into<String>,
        encrypted_payload: impl Into<String>,
    ) -> Self {
        Self {
            secret_material_ref: Redacted::new(secret_material_ref.into()),
            encrypted_payload: Redacted::new(encrypted_payload.into()),
        }
    }

    /// Returns the internal secret reference.
    #[must_use]
    pub fn secret_material_ref(&self) -> &str {
        self.secret_material_ref.expose_str()
    }

    /// Returns the encrypted payload.
    #[must_use]
    pub fn encrypted_payload(&self) -> &str {
        self.encrypted_payload.expose_str()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_diagnostics_redact_material() {
        let reference = "credential-reference-sentinel";
        let encrypted = "credential-payload-sentinel";
        let secret = CredentialSecret::new(reference, encrypted);
        let debug = format!("{secret:?}");
        assert!(!debug.contains(reference));
        assert!(!debug.contains(encrypted));
        assert_eq!(secret.secret_material_ref(), reference);
        assert_eq!(secret.encrypted_payload(), encrypted);
    }
}
