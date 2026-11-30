//! Binding a coordinator to its Delta root when the root may already hold logs.

use super::{DeltaCommitCoordinator, ROOT_MIGRATION_REQUIRED};
use crate::error::{DeltaError, Result};

impl DeltaCommitCoordinator {
    /// Refuses to bind an unbound coordinator over a log version it never reserved.
    ///
    /// A coordinator binds its root before it reserves `latest + 1`, so that log
    /// version must not exist yet. Without committed history, a registered
    /// location must hold no object under `_delta_log/` at all: any object there
    /// belongs to an incarnation this coordinator has no record of. The default
    /// `tables/{table_id}` root is keyed by this table's own id, so it is checked
    /// by exact key and needs no listing.
    pub(super) async fn require_next_log_slot_free(&self, latest: i64) -> Result<()> {
        let occupied = if latest < 0 && !self.is_canonical_root() {
            let page = self
                .log_storage
                .list_page_meta(&self.paths.delta_log_prefix(), None, 1)
                .await?;
            !page.objects.is_empty() || page.next_start_after.is_some()
        } else {
            let next = self.paths.delta_log_json(latest.saturating_add(1))?;
            self.log_storage.head_raw(&next).await?.is_some()
        };
        if occupied {
            return Err(DeltaError::conflict(ROOT_MIGRATION_REQUIRED));
        }
        Ok(())
    }
}
