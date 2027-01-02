//! Orphan report of a protected workspace. It never deletes.
//!
//! A protected history has no exceptions: its pointer, its reservation and every
//! manifest have one origin, and it goes back to a first publication that replaced
//! the pending pointer. So the walk reads all of it, or fails. There is no report if
//!
//! - the workspace is not admitted, which includes a missing pointer, an ordinary
//!   one, and a retired root manifest under a pending pointer;
//! - a manifest is missing, damaged, or not the predecessor of the one before it;
//! - a manifest names a directory that is not the one of its artifacts;
//! - the history has more than [`MAX_HISTORY`] manifests;
//! - the pointer changed while the walk ran.
//!
//! A reported path is a candidate. A publication that is still running has written
//! some of its objects, and no manifest refers to them yet.
//!
//! # Why a repair is refused
//!
//! Two things are missing before a deletion can be safe here. The age of the report
//! replaces neither.
//!
//! 1. A way to end every outstanding right to publish, and to keep publications out
//!    while a deletion runs. A publisher can pause between its last check of the lock
//!    and its pointer write for longer than any report age. Its conditional write
//!    still succeeds if the pointer did not change, and then it selects objects that
//!    a cleanup deleted meanwhile.
//! 2. A deletion bound to the version of the object that was judged. Manifest IDs
//!    are reused: after one repair deletes an abandoned manifest, a publication can
//!    write and select that path again, and a second repair with the same report
//!    would delete it. Another read before a plain delete does not close that gap.

use super::{OrchestrationReconciler, ProtectedReferences};
use crate::error::{Error, Result};
use crate::orchestration::compactor::MicroCompactor;
use crate::orchestration::compactor::pointer::{self, LogicalPointer, ReadPointer};
use crate::orchestration::compactor::protection::damaged_state;
use crate::orchestration::compactor::service::bound_artifacts;
use crate::orchestration::state::SelectedAncestry;
use crate::paths::orchestration_manifest_pointer_path;

/// Most manifests of one history that a walk reads.
///
/// It bounds the time and the memory of one report. A longer history is not damaged,
/// but it gets no report. The walk reads no manifest beyond the limit.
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
    /// Refuses to delete anything. The module documentation says what is missing.
    pub(super) fn refuse_repair(&self) -> Result<()> {
        self.compactor
            .require_unprotected_mode("orphan deletion, which is report-only here")
    }

    /// Returns everything that the complete history refers to.
    pub(super) async fn references(&self) -> Result<ProtectedReferences> {
        let storage = self.compactor.scoped_storage();
        let workspace = self.compactor.workspace_mode();
        let observed = pointer::read_as(storage, workspace, ReadPointer::Versioned).await?;
        let _admission = self.compactor.admit_selection(&observed.decoded).await?;
        let version = observed
            .physical_version
            .ok_or_else(|| Error::storage("orchestration pointer read has no physical version"))?;
        let mut references = ProtectedReferences::default();
        if matches!(observed.decoded.logical, LogicalPointer::Selected(_)) {
            let mut ancestry = SelectedAncestry::new(storage, &observed.decoded)?;
            while !ancestry.is_finished() {
                if references.hops.len() == self.max_history {
                    return Err(Error::storage(format!(
                        "this workspace gets no orphan report: its history has more than {} \
                         manifests",
                        self.max_history
                    )));
                }
                let Some((path, _, manifest)) = ancestry.next().await? else {
                    break;
                };
                // The directories below come from IDs, and readers use the paths.
                bound_artifacts(&manifest).map_err(|_| {
                    damaged_state("a manifest names other directories than its artifacts have")
                })?;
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
        let current = storage
            .head_raw(orchestration_manifest_pointer_path())
            .await?;
        if current.is_none_or(|current| current.version != version) {
            return Err(arco_core::Error::PreconditionFailed {
                message: "the orchestration pointer changed while its history was read".into(),
            }
            .into());
        }
        Ok(references)
    }
}

#[cfg(test)]
impl OrchestrationReconciler {
    /// Lowers the limit of a protected walk.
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
}
