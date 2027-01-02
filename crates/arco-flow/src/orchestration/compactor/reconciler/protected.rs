//! Orphan cleanup of a protected workspace.
//!
//! A protected history has no exceptions: its pointer, its reservation and every
//! manifest have one origin, and it goes back to a first publication that replaced
//! the pending pointer. So the walk reads all of it, or fails. Cleanup deletes
//! nothing if
//!
//! - the workspace is not admitted, which includes a missing pointer, an ordinary
//!   one, and a retired root manifest under a pending pointer;
//! - a manifest is missing, damaged, or not the predecessor of the one before it;
//! - the history has more than [`MAX_HISTORY`] manifests;
//! - the pointer changed while the walk ran.
//!
//! It reads the pointer again before each manifest or directory that it deletes, and
//! stops there if it changed. What it deleted before was unreferenced under the
//! earlier pointer. Storage cannot bind that read and the deletion together. Between
//! them, as in an ordinary workspace, only the quarantine of the report protects an
//! object that a slow publication is about to select.
//!
//! A claimed pointer can be checked, but a repair refuses it, as in an ordinary
//! workspace.

use arco_core::ScopedStorage;

use super::{OrchestrationReconciler, ProtectedReferences};
use crate::error::{Error, Result};
use crate::orchestration::compactor::MicroCompactor;
use crate::orchestration::compactor::pointer::{self, LogicalPointer, ReadPointer};
use crate::orchestration::compactor::protection::damaged_state;
use crate::orchestration::state::SelectedAncestry;
use crate::paths::orchestration_manifest_pointer_path;

/// Most manifests of one history that a walk reads.
///
/// It bounds the time and the memory of one pass. A longer history is not damaged,
/// but its cleanup stays off, and each pass says so.
pub(super) const MAX_HISTORY: usize = 65_536;

/// Walks the history of a protected workspace for the compactor that serves it.
#[derive(Clone)]
pub(super) struct ProtectedWalk {
    compactor: MicroCompactor,
    max_history: usize,
}

impl MicroCompactor {
    /// Creates the reconciler for the workspace of this compactor. It serves the
    /// same workspaces as the compactor does.
    #[must_use]
    pub fn reconciler(&self) -> OrchestrationReconciler {
        let mut reconciler = OrchestrationReconciler::new(self.scoped_storage().clone());
        if self.workspace_mode().is_protected() {
            reconciler.protected = Some(ProtectedWalk {
                compactor: self.clone(),
                max_history: MAX_HISTORY,
            });
        }
        reconciler
    }
}

impl ProtectedWalk {
    /// Returns everything that the complete history refers to.
    pub(super) async fn references(&self, mode: ReadPointer) -> Result<ProtectedReferences> {
        // Both of these read a version. Only the second one is for effects.
        let mode = match mode {
            ReadPointer::Logical => ReadPointer::Versioned,
            _ => ReadPointer::LegacyWrite,
        };
        let storage = self.compactor.scoped_storage();
        let workspace = self.compactor.workspace_mode();
        let observed = pointer::read_as(storage, workspace, mode).await?;
        let _admission = self.compactor.admit_selection(&observed.decoded).await?;
        let version = observed
            .physical_version
            .ok_or_else(|| Error::storage("orchestration pointer read has no physical version"))?;
        let mut references = ProtectedReferences::default();
        if matches!(observed.decoded.logical, LogicalPointer::Selected(_)) {
            let mut ancestry = SelectedAncestry::new(storage, &observed.decoded)?;
            while let Some((path, _, manifest)) = ancestry.next().await? {
                if references.hops.len() == self.max_history {
                    return Err(Error::storage(format!(
                        "orphan cleanup of this workspace is off: its history has more than {} \
                         manifests; nothing was deleted",
                        self.max_history
                    )));
                }
                let first = manifest.previous_manifest_path.is_none();
                if manifest
                    .replay
                    .as_ref()
                    .is_none_or(|replay| replay.from_genesis != first)
                {
                    return Err(damaged_state(
                        "its history does not end at a recorded first publication",
                    ));
                }
                if references.current_manifest_path.is_none() {
                    references.current_manifest_path = Some(path.clone());
                }
                references.record_hop(path, &manifest);
            }
        }
        require_pointer_version(storage, &version).await?;
        references.pinned_pointer_version = Some(version);
        Ok(references)
    }
}

impl OrchestrationReconciler {
    /// Lowers the limit of a protected walk.
    #[cfg(test)]
    #[must_use]
    pub(in crate::orchestration::compactor) const fn with_max_history(
        mut self,
        max_history: usize,
    ) -> Self {
        if let Some(walk) = &mut self.protected {
            walk.max_history = max_history;
        }
        self
    }

    /// Requires that the pointer is still the one that the walk started from. An
    /// ordinary workspace has no such rule, and this reads nothing there.
    pub(super) async fn require_pinned_pointer(
        &self,
        references: &ProtectedReferences,
    ) -> Result<()> {
        match &references.pinned_pointer_version {
            Some(version) => require_pointer_version(&self.storage, version).await,
            None => Ok(()),
        }
    }
}

async fn require_pointer_version(storage: &ScopedStorage, version: &str) -> Result<()> {
    let current = storage
        .head_raw(orchestration_manifest_pointer_path())
        .await?;
    if current.is_some_and(|current| current.version == version) {
        return Ok(());
    }
    Err(arco_core::Error::PreconditionFailed {
        message: "the orchestration pointer changed during orphan cleanup; nothing more was \
                  deleted"
            .into(),
    }
    .into())
}
