//! Point-only storage seam for the production schema interpreter.

use bytes::Bytes;
use std::future::Future;

use crate::error::Result;
use crate::state_store::{ArcoStateTxn, ControlMvpTxn, VersionedValue};

// No publication or policy owner moves into this seam: the caller supplies one
// pinned transaction and commits its receipt/outbox through the existing path.
/// Transaction-local point operations used by the production schema interpreter.
///
/// Reads bind one pinned revision and overlay staged writes. Puts stage only;
/// callers discard the transaction on error and own publication and authorization.
pub trait SchemaPointTxn: Send {
    // Reads use one pinned revision and include this transaction's staged writes.
    /// Reads the selected value and generation.
    fn point_get(
        &mut self,
        key: &[u8],
    ) -> impl Future<Output = Result<Option<VersionedValue>>> + Send;
    // Stage only; the caller must discard all staged changes on interpreter error.
    /// Stages bytes without publishing them.
    fn point_put(&mut self, key: &[u8], value: Bytes) -> impl Future<Output = Result<()>> + Send;
    /// Stages deletion for a rename. Point stores without tombstones must refuse it.
    fn point_delete(&mut self, _key: &[u8]) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Err(
            crate::error::CatalogError::UnsupportedAuthorityFormat {
                message: "point transaction does not support deletion".into(),
            },
        ))
    }
    // Record a commit-time precondition against that same pinned revision.
    /// Records absence for validation at publication.
    fn point_assert_absent(&mut self, key: &[u8]) -> impl Future<Output = Result<()>> + Send;
}

impl SchemaPointTxn for ControlMvpTxn {
    async fn point_get(&mut self, key: &[u8]) -> Result<Option<VersionedValue>> {
        ArcoStateTxn::get(self, key).await
    }
    async fn point_put(&mut self, key: &[u8], value: Bytes) -> Result<()> {
        ArcoStateTxn::put(self, key, value).await
    }
    async fn point_delete(&mut self, key: &[u8]) -> Result<()> {
        ArcoStateTxn::delete(self, key).await
    }
    async fn point_assert_absent(&mut self, key: &[u8]) -> Result<()> {
        ArcoStateTxn::assert_absent(self, key).await
    }
}

#[cfg(test)]
mod tests;

#[cfg(feature = "test-utils")]
mod fixture;
#[cfg(feature = "test-utils")]
pub use fixture::{
    SchemaCreateFixture, interpret_schema_fixture, rename_fixture_name_key, rename_fixture_row_key,
    rename_fixture_rows, schema_fixture_rows,
};
