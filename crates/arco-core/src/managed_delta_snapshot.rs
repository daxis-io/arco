//! Immutable managed Delta input identity shared by UC and Flow.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ScopedStorage;

/// Last version supported by bounded reads that replay from version zero.
pub const MAX_PINNED_DELTA_VERSION: i64 = 15;

/// Server-owned key in the existing accepted task payload.
pub const MANAGED_DELTA_SNAPSHOT_PAYLOAD: &str = "managedDeltaSnapshot";

/// A reference is not a read grant and contains no location or credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManagedDeltaSnapshotRef {
    /// Exact tenant of the registered table.
    pub tenant: String,
    /// Exact workspace of the registered table.
    pub workspace: String,
    /// Registered UC catalog incarnation.
    pub catalog_id: Uuid,
    /// Registered table incarnation, not its name.
    pub table_id: Uuid,
    /// Explicit owner-finalized Delta version.
    pub delta_version: i64,
    /// Snapshot ID from UC's verified Delta reader.
    pub snapshot_id: String,
    /// SHA-256 of the canonical retained descriptor.
    pub descriptor_sha256: String,
}

impl ManagedDeltaSnapshotRef {
    /// Tests the reference's syntax and scope before resolving any storage keys.
    #[must_use]
    pub fn matches_scope(&self, storage: &ScopedStorage) -> bool {
        storage.scope().workspace_id() == Some(self.workspace.as_str())
            && self.tenant == storage.tenant_id()
            && (0..=MAX_PINNED_DELTA_VERSION).contains(&self.delta_version)
            && is_snapshot_digest(&self.snapshot_id)
            && is_snapshot_digest(&self.descriptor_sha256)
    }
}

/// Tests the canonical spelling of a snapshot or descriptor digest.
#[must_use]
pub fn is_snapshot_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The consumer's complete workspace scope. It is not an Arco tenant claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotWorkspaceScope {
    /// Organization on the consumer side.
    pub organization_id: String,
    /// Application within the organization.
    pub application_id: String,
    /// Environment within the application.
    pub environment_id: String,
    /// Workspace within the environment.
    pub workspace_id: String,
}

impl SnapshotWorkspaceScope {
    /// Refuses missing or malformed mapping components without normalizing them.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        [
            &self.organization_id,
            &self.application_id,
            &self.environment_id,
            &self.workspace_id,
        ]
        .into_iter()
        .all(|id| {
            !id.is_empty()
                && id.len() <= 256
                && id.trim() == id
                && !id.chars().any(char::is_control)
        })
    }
}

/// Exact Turntable `SnapshotKey` wire fields. The consumer derives its own DO name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedDeltaSnapshotKey {
    /// Full workspace scope from the server's explicit pilot mapping.
    pub workspace: SnapshotWorkspaceScope,
    /// Stable Arco UC catalog UUID, as a string.
    pub catalog_id: String,
    /// Stable Arco UC table UUID, as a string.
    pub table_id: String,
    /// Exact UC snapshot ID.
    pub snapshot_id: String,
    /// Exact finalized Delta version (unsigned in the consumer contract).
    pub delta_version: u64,
}

/// Frozen input binding. The reader lease is an opaque reference, not a capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManagedDeltaSnapshotBinding {
    /// Consumer key, without Arco-only verification data.
    pub key: ManagedDeltaSnapshotKey,
    /// Arco-selected retention record reference.
    pub reader_lease_ref: String,
    /// SHA-256 of the canonical Arco descriptor.
    pub descriptor_sha256: String,
}

impl ManagedDeltaSnapshotBinding {
    /// Reconstructs the Arco reference using the authenticated storage scope.
    /// The host must independently check the consumer workspace mapping.
    #[must_use]
    pub fn arco_reference(&self, storage: &ScopedStorage) -> Option<ManagedDeltaSnapshotRef> {
        let catalog_id = Uuid::parse_str(&self.key.catalog_id).ok()?;
        let table_id = Uuid::parse_str(&self.key.table_id).ok()?;
        if catalog_id.to_string() != self.key.catalog_id
            || table_id.to_string() != self.key.table_id
            || !self.key.workspace.is_valid()
            || !is_reader_lease_ref(&self.reader_lease_ref)
        {
            return None;
        }
        let reference = ManagedDeltaSnapshotRef {
            tenant: storage.tenant_id().into(),
            workspace: storage.workspace_id().into(),
            catalog_id,
            table_id,
            delta_version: i64::try_from(self.key.delta_version).ok()?,
            snapshot_id: self.key.snapshot_id.clone(),
            descriptor_sha256: self.descriptor_sha256.clone(),
        };
        reference.matches_scope(storage).then_some(reference)
    }
}

/// One original object authenticated by the UC bounded Delta reader.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedDeltaSnapshotObject {
    /// Canonical table-relative path, derived by the reader.
    pub path: String,
    /// Exact byte count.
    pub byte_size: u64,
    /// Lowercase SHA-256 of the original bytes.
    pub sha256: String,
}

/// Tests the opaque lease identifier syntax without looking up any object.
#[must_use]
pub fn is_reader_lease_ref(value: &str) -> bool {
    value
        .strip_prefix("pin_")
        .is_some_and(|id| ulid::Ulid::from_string(id).is_ok_and(|parsed| parsed.to_string() == id))
}
