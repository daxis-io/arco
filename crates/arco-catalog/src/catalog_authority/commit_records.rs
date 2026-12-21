//! Commit record codecs shared by the production writer and indexed qualification.

use super::{StateScope, StateToken};

/// Source identity for record encoding, never a readable `StateToken` capability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitSource {
    /// Authority scope whose transaction owns these records.
    pub scope: StateScope,
    /// Selected logical revision after successful publication.
    pub sequence: u64,
    /// Stable pre-publication commit identifier.
    pub manifest_id: String,
}
impl CommitSource {
    pub(super) fn from_token(token: &StateToken) -> Self {
        Self {
            scope: token.scope().clone(),
            sequence: token.logical_sequence(),
            manifest_id: token.authority_manifest_id().into(),
        }
    }
    pub(super) fn logical_sequence(&self) -> u64 {
        self.sequence
    }
    pub(super) fn authority_manifest_id(&self) -> &str {
        &self.manifest_id
    }
}

#[cfg(feature = "test-utils")]
mod fixture;
#[cfg(feature = "test-utils")]
pub use fixture::{
    FrozenPointCommit, PointCommitContext, PointCommitPreparation, freeze_rename_commit,
    freeze_schema_commit, prepare_point_commit,
};
#[cfg(feature = "test-utils")]
pub use fixture::{
    FrozenPointCommit as FrozenSchemaCommit, PointCommitContext as SchemaCommitContext,
    PointCommitPreparation as SchemaCommitPreparation,
    prepare_point_commit as prepare_schema_commit,
};
