//! Exact-key reads of coordinator-finalized Delta log entries.

use arco_core::ScopedStorage;
use arco_core::storage::StorageBackend as _;
use bytes::Bytes;

use super::{DeltaCommitCoordinator, Result, sha256_hex};

/// Maximum bytes per commit in the bounded read profile.
pub const MAX_LOG_BYTES: u64 = 256 * 1024;

/// One member of a pinned prefix, bound to the coordinator's analytical store.
pub struct FinalizedLogObject<'a> {
    store: &'a ScopedStorage,
    root: &'a str,
    relative_path: String,
    digest: String,
}

impl DeltaCommitCoordinator {
    /// Pins the complete prefix through `version` without listing the log directory.
    ///
    /// # Errors
    /// Rejects unavailable digests, unsupported roots and unfinalized versions.
    pub async fn finalized_log_objects(&self, version: i64) -> Result<Vec<FinalizedLogObject<'_>>> {
        let digests = self.pinned_log_digests(version).await?;
        let root = self.paths.table_root();
        (0..=version)
            .zip(digests)
            .map(|(index, digest)| {
                let path = self.paths.delta_log_json(index)?;
                let relative_path = path
                    .strip_prefix(root)
                    .and_then(|s| s.strip_prefix('/'))
                    .ok_or_else(|| {
                        super::DeltaError::bad_request("pinned_delta_version_or_root_unsupported")
                    })?;
                Ok(FinalizedLogObject {
                    store: &self.log_storage,
                    root,
                    relative_path: relative_path.to_owned(),
                    digest,
                })
            })
            .collect()
    }
}

impl FinalizedLogObject<'_> {
    /// Table-relative path for governance and snapshot identity.
    #[must_use]
    pub fn relative_path(&self) -> &str {
        &self.relative_path
    }

    /// SHA-256 recorded by the coordinator.
    #[must_use]
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// Reads only this entry and verifies its recorded identity.
    ///
    /// # Errors
    /// Fails if the object is missing, changed, empty or over budget.
    pub async fn read(&self, limit: u64) -> std::result::Result<Bytes, PinnedReadError> {
        let path = format!("{}/{}", self.root, self.relative_path);
        read_pinned_bytes(self.store, &path, &self.digest, limit.min(MAX_LOG_BYTES)).await
    }
}

/// Failure to read an exact-key, digest-pinned object.
#[derive(Debug, thiserror::Error)]
pub enum PinnedReadError {
    /// Storage could not complete the request.
    #[error(transparent)]
    Storage(#[from] arco_core::Error),
    /// No object exists at the pinned key.
    #[error("pinned object missing")]
    Missing,
    /// The size or digest differs from the pin.
    #[error("pinned object identity mismatch")]
    Changed,
    /// The object exceeds the remaining read budget.
    #[error("pinned object exceeds byte limit")]
    Limit,
}

/// Reads a single digest-pinned object. The caller authorizes its path before calling.
///
/// # Errors
/// Rejects missing, empty, oversized, short or digest-mismatched content.
pub async fn read_pinned_bytes(
    store: &ScopedStorage,
    path: &str,
    digest: &str,
    limit: u64,
) -> std::result::Result<Bytes, PinnedReadError> {
    let meta = store
        .head_raw(path)
        .await?
        .ok_or(PinnedReadError::Missing)?;
    if meta.size > limit {
        return Err(PinnedReadError::Limit);
    }
    if meta.size == 0 {
        return Err(PinnedReadError::Changed);
    }
    // A clamped range ending past EOF detects growth even when the old bytes are a prefix.
    let end = meta.size.saturating_add(1).min(limit);
    let bytes = store.get_range(path, 0..end).await?;
    if u64::try_from(bytes.len()).ok() != Some(meta.size) || sha256_hex(&bytes) != digest {
        return Err(PinnedReadError::Changed);
    }
    if end == meta.size {
        // At the byte limit there is no room to probe EOF in the range request.
        let after = store
            .head_raw(path)
            .await?
            .ok_or(PinnedReadError::Missing)?;
        if after.size != meta.size || after.version != meta.version || after.etag != meta.etag {
            return Err(PinnedReadError::Changed);
        }
    }
    Ok(bytes)
}
