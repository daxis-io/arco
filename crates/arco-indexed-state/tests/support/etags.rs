//! Content versions over a test backend with an inner memory store.
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::Backend;

pub(super) fn etag(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Replaces an object whose bytes still have this hash. The wrapped store
/// compares its own version, so nothing can change in between.
pub(super) async fn replace(
    data: &Backend,
    path: &str,
    bytes: Bytes,
    expected: &str,
) -> arco_core::Result<WriteResult> {
    let (current, meta) = data.inner.get_bounded_with_meta(path, 1 << 20).await?;
    if etag(&current) != expected {
        return Ok(WriteResult::PreconditionFailed {
            current_version: etag(&current),
        });
    }
    data.put(path, bytes, WritePrecondition::MatchesVersion(meta.version))
        .await
}

/// Versions that depend on the bytes alone, as R2 and S3 compare them. Equal
/// bytes bring an old version back, which the counter of the memory store hides.
pub(super) struct Etags(pub(super) Arc<Backend>);

#[async_trait]
impl StorageBackend for Etags {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.0.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let (bytes, mut meta) = self.0.get_bounded_with_meta(path, max_bytes).await?;
        meta.version = etag(&bytes);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.0.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let version = etag(&data);
        let answer = match precondition {
            WritePrecondition::MatchesVersion(expected) => {
                replace(&self.0, path, data, &expected).await?
            }
            other => self.0.put(path, data, other).await?,
        };
        Ok(match answer {
            WriteResult::Success { .. } => WriteResult::Success { version },
            refused @ WriteResult::PreconditionFailed { .. } => refused,
        })
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.0.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.0.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<arco_core::storage::ListPage> {
        self.0.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let Some(mut meta) = self.0.head(path).await? else {
            return Ok(None);
        };
        meta.version = etag(&self.0.inner.get(path).await?);
        Ok(Some(meta))
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.0.signed_url(path, expiry).await
    }
}
