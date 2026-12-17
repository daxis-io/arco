//! Point-only storage seam for the production schema interpreter.

use bytes::Bytes;
use std::future::Future;

use crate::error::Result;
use crate::state_store::{ArcoStateTxn, ControlMvpTxn, VersionedValue};

// No publication or policy owner moves into this seam: the caller supplies one
// pinned transaction and commits its receipt/outbox through the existing path.
pub(super) trait SchemaPointTxn: Send {
    // Reads use one pinned revision and include this transaction's staged writes.
    fn point_get(
        &mut self,
        key: &[u8],
    ) -> impl Future<Output = Result<Option<VersionedValue>>> + Send;
    // Stage only; the caller must discard all staged changes on interpreter error.
    fn point_put(&mut self, key: &[u8], value: Bytes) -> impl Future<Output = Result<()>> + Send;
    // Record a commit-time precondition against that same pinned revision.
    fn point_assert_absent(&mut self, key: &[u8]) -> impl Future<Output = Result<()>> + Send;
}

impl SchemaPointTxn for ControlMvpTxn {
    async fn point_get(&mut self, key: &[u8]) -> Result<Option<VersionedValue>> {
        ArcoStateTxn::get(self, key).await
    }
    async fn point_put(&mut self, key: &[u8], value: Bytes) -> Result<()> {
        ArcoStateTxn::put(self, key, value).await
    }
    async fn point_assert_absent(&mut self, key: &[u8]) -> Result<()> {
        ArcoStateTxn::assert_absent(self, key).await
    }
}

#[cfg(test)]
mod tests;
