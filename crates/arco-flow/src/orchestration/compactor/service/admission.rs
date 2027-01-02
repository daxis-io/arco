//! Admission of effects, and the rules of protected mode for each entry point.
//!
//! Every function here returns at once, without a storage request, for a
//! component that serves ordinary workspaces.

use std::collections::BTreeSet;

use arco_core::ScopedStorage;

use super::{
    ClaimedPointer, DecodedPointer, Error, LogicalPointer, MicroCompactor, OrchestrationManifest,
    PublishManifestError, ReadPointer, Result, fold_capabilities, pointer,
};
use crate::error::PROTECTED_WORKSPACE;
use crate::orchestration::compactor::bootstrap::{read_protected_origin, refuse_ordinary_pointer};
use crate::orchestration::compactor::manifest::manifest_supports;
use crate::orchestration::compactor::protection::{
    Admission, ProtectedIds, WorkspaceMode, damaged_state, protected_capabilities,
    requires_recreation,
};

impl MicroCompactor {
    /// Sets which workspaces this compactor serves.
    ///
    /// Every protected manifest records lease expiry, so protected mode turns
    /// that on.
    #[must_use]
    pub(in crate::orchestration) const fn with_workspace_mode(
        mut self,
        workspace: WorkspaceMode,
    ) -> Self {
        self.workspace = workspace;
        if workspace.is_protected() {
            self.lease_expiry_fold_supported = true;
        }
        self
    }

    /// Returns the storage of the one workspace that this compactor serves.
    pub(in crate::orchestration) const fn scoped_storage(&self) -> &ScopedStorage {
        &self.storage
    }

    /// Decides whether this component may cause effects in its workspace.
    ///
    /// A caller that appends holds the compaction lock, so nothing it read here
    /// can be replaced by another lock holder before its own publication.
    ///
    /// # Errors
    ///
    /// In protected mode, refuses the workspace unless the reservation, the
    /// pointer and the manifest have one origin and the manifest records both
    /// capabilities. The refusal is [`Error::WorkspaceRequiresRecreation`] if the
    /// scope holds something ordinary that a restore cannot replace, and
    /// [`Error::ProtectedWorkspaceDamaged`] for anything else that is wrong.
    pub(in crate::orchestration) async fn admit_effects(&self) -> Result<Admission> {
        if !self.workspace.is_protected() {
            return Ok(Admission::new(self.workspace, self.storage.clone()));
        }
        let mode = ReadPointer::Manifest {
            legacy_effects: true,
        };
        let observed = pointer::read_as(&self.storage, self.workspace, mode).await?;
        self.admit_selection(&observed.decoded).await
    }

    /// Returns which workspaces this compactor serves.
    pub(in crate::orchestration) const fn workspace_mode(&self) -> WorkspaceMode {
        self.workspace
    }

    /// Judges a pointer that was already read, and reads the manifest it selects.
    pub(in crate::orchestration) async fn admit_selection(
        &self,
        decoded: &DecodedPointer,
    ) -> Result<Admission> {
        decoded.require_kind(&self.storage, self.workspace).await?;
        let (manifest, _) = self
            .manifest_and_snapshot(&decoded.logical, decoded.protected)
            .await?;
        self.admit(decoded, &manifest).await
    }

    /// Judges a pointer and the manifest it selects, which were already read.
    pub(super) async fn admit(
        &self,
        decoded: &DecodedPointer,
        manifest: &OrchestrationManifest,
    ) -> Result<Admission> {
        if !self.workspace.is_protected() {
            return Ok(Admission::new(self.workspace, self.storage.clone()));
        }
        let required = protected_capabilities();
        if let Some(capability) = fold_capabilities::first_unsupported(&required) {
            return Err(Error::configuration(format!(
                "a protected workspace requires fold capability '{capability}', which this \
                 build does not implement"
            )));
        }
        let Some(ids) = decoded.protected else {
            return Err(refuse_ordinary_pointer(&self.storage).await);
        };
        let origin_id = read_protected_origin(&self.storage).await?;
        if ids.origin_id != origin_id {
            return Err(damaged_state(
                "its pointer does not have the origin of its reservation",
            ));
        }
        // A pending pointer selects nothing. Its first publication is checked instead.
        if matches!(decoded.logical, LogicalPointer::Selected(_)) {
            if manifest.uses_worker_pull() {
                return Err(requires_recreation("worker pull owns its manifest"));
            }
            if manifest.protected_origin_id != Some(origin_id) {
                return Err(damaged_state(
                    "its manifest does not have the origin of its reservation",
                ));
            }
            if let Some(capability) = required
                .iter()
                .find(|capability| !manifest_supports(manifest, capability))
            {
                return Err(damaged_state(format!(
                    "its manifest does not record '{capability}'"
                )));
            }
        }
        Ok(Admission::new(self.workspace, self.storage.clone()))
    }

    /// Requires that a request to compact a protected workspace names what its
    /// manifest must record. A caller that does not know the protection, or that
    /// skipped admission, cannot name it.
    pub(super) fn require_protection_named(
        &self,
        requested: &BTreeSet<String>,
        first_publication: bool,
    ) -> Result<()> {
        if !self.workspace.is_protected() {
            return Ok(());
        }
        let missing = protected_capabilities().into_iter().find(|capability| {
            (first_publication || capability == fold_capabilities::COMPLETION_RECORD_V1)
                && !requested.contains(capability)
        });
        missing.map_or(Ok(()), |capability| {
            Err(Error::Core(arco_core::Error::Validation {
                message: format!(
                    "compaction of a protected workspace must name fold capability '{capability}'"
                ),
            }))
        })
    }

    /// Refuses an operation that protected mode does not have, whatever the
    /// workspace holds.
    pub(in crate::orchestration) fn require_unprotected_mode(&self, operation: &str) -> Result<()> {
        if self.workspace.is_protected() {
            return Err(Error::ProtectedWorkspace {
                message: format!("{PROTECTED_WORKSPACE}: refused {operation}"),
            });
        }
        Ok(())
    }

    /// Returns the IDs that the next publication must keep, from the exact
    /// pointer that it replaces.
    ///
    /// No caller can supply them. An ordinary publication has none. A claimed
    /// publication takes them from the pointer it claimed, and the exact version of
    /// that claim is the condition of its write.
    pub(super) async fn predecessor_ids(
        &self,
        current_pointer_version: &str,
        claim: Option<&ClaimedPointer<'_>>,
    ) -> std::result::Result<Option<ProtectedIds>, PublishManifestError> {
        if !self.workspace.is_protected() {
            return Ok(None);
        }
        let ids = if let Some(claim) = claim {
            if claim.version != current_pointer_version {
                return Err(PublishManifestError::ConcurrentWrite);
            }
            claim.decoded.protected
        } else {
            let observed =
                pointer::read_as(&self.storage, self.workspace, ReadPointer::LegacyWrite).await?;
            if observed.physical_version.as_deref() != Some(current_pointer_version) {
                return Err(PublishManifestError::ConcurrentWrite);
            }
            observed.decoded.protected
        };
        ids.map(Some)
            .ok_or_else(|| damaged_state("its pointer changed to an ordinary one").into())
    }
}
