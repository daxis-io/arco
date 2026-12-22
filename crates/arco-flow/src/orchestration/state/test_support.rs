//! Read-only inspection of the selected fold for cross-crate tests.

use std::collections::BTreeSet;

use arco_core::ScopedStorage;

use crate::error::Result;
use crate::orchestration::compactor::{FoldState, MicroCompactor, TaskState};

/// Selected manifest identity and fold. Equality includes the full reconstructed fold.
#[derive(Debug, PartialEq, Eq)]
pub struct SelectedFold {
    /// Selected manifest identifier.
    pub manifest_id: String,
    /// Selected manifest revision.
    pub revision_ulid: String,
    /// Whether the selected manifest uses worker pull.
    pub uses_worker_pull: bool,
    /// Fold capabilities recorded on the selected manifest.
    pub fold_capabilities: BTreeSet<String>,
    fold: FoldState,
}

impl SelectedFold {
    /// Returns the run key if the named run is the only run in the fold.
    #[must_use]
    pub fn only_run_key(&self, run_id: &str) -> Option<&str> {
        if self.fold.runs.len() == 1 {
            self.fold.runs.get(run_id)?.run_key.as_deref()
        } else {
            None
        }
    }

    /// Whether the fold has exactly one task and it is ready for dispatch.
    #[must_use]
    pub fn has_one_ready_task(&self) -> bool {
        self.fold.tasks.len() == 1
            && self
                .fold
                .tasks
                .values()
                .all(|task| task.state == TaskState::Ready)
    }

    /// Number of timer rows in the fold.
    #[must_use]
    pub fn timer_count(&self) -> usize {
        self.fold.timers.len()
    }

    /// Number of dispatch outbox rows in the fold.
    #[must_use]
    pub fn dispatch_count(&self) -> usize {
        self.fold.dispatch_outbox.len()
    }
}

/// Reports whether the workspace has a selected manifest.
///
/// # Errors
/// Returns a read error if the pointer or selected manifest is unreadable.
pub async fn has_selected_manifest(storage: ScopedStorage) -> Result<bool> {
    Ok(MicroCompactor::new(storage)
        .visible_manifest()
        .await?
        .is_some())
}

/// Reconstructs the fold through the same reader used by orchestration state.
///
/// # Errors
/// Returns a read error if the selected manifest or fold cannot be loaded.
pub async fn load_selected_fold(storage: ScopedStorage) -> Result<SelectedFold> {
    let (manifest, fold) = MicroCompactor::new(storage).load_state().await?;
    Ok(SelectedFold {
        uses_worker_pull: manifest.uses_worker_pull(),
        manifest_id: manifest.manifest_id,
        revision_ulid: manifest.revision_ulid,
        fold_capabilities: manifest.fold_capabilities,
        fold,
    })
}
