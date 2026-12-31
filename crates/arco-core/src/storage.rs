//! Storage backend abstraction for object storage (GCS, S3, local).
//!
//! This module defines the core storage contract that all backends must implement.
//! The contract matches the architecture docs:
//! - Conditional writes with preconditions
//! - Object metadata including `last_modified` and `etag`
//! - Signed URL generation for direct access
//!
//! ## Multi-Cloud Compatibility
//!
//! The storage version token is an opaque `String` to support different backends:
//! - GCS: Uses numeric generation (stored as string)
//! - S3: Uses `ETag` or version ID (already strings)
//! - Azure: Uses `ETag`
//!
//! This abstraction avoids leaking GCS-specific assumptions into the catalog layer.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::ops::{Bound, Range};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;

use crate::error::{Error, Result};

/// Precondition for conditional writes (CAS operations).
///
/// The version token is opaque - backends interpret it according to their semantics:
/// - GCS: Numeric generation as string
/// - S3: `ETag` or version ID
/// - Azure: `ETag`
#[derive(Debug, Clone)]
pub enum WritePrecondition {
    /// Write only if object does not exist.
    DoesNotExist,
    /// Write only if object's version matches the given token.
    MatchesVersion(String),
    /// Write unconditionally.
    None,
}

/// Result of a conditional write.
#[derive(Debug, Clone)]
pub enum WriteResult {
    /// Write succeeded, returns new version token.
    Success {
        /// The new version token after the write.
        version: String,
    },
    /// Precondition failed: the write was not applied.
    PreconditionFailed {
        /// The object's version read back after the write was not applied,
        /// or an empty string when the object does not exist.
        ///
        /// It is usually the version that made the precondition fail. It can
        /// also equal the expected version, when the store refused the write
        /// without a competing write landing, for example S3's
        /// `409 ConditionalRequestConflict` to concurrent `If-Match` writes.
        /// It therefore does not prove that another writer advanced the object.
        current_version: String,
    },
}

/// The outcome of checking a PUT before sending it to storage.
///
/// The request owns its exact path, bytes and condition and borrows the
/// backend that checked them. Dropping it before submission sends nothing.
#[must_use = "a prepared write has not been sent"]
pub enum PutPreparation<'a> {
    /// A one-use request. An error while awaiting it can mean a lost reply.
    Ready(BoxFuture<'a, Result<WriteResult>>),
    /// The condition was already false during preflight. No PUT was sent.
    PreconditionFailed {
        /// Version observed during the check.
        current_version: String,
    },
}

impl PutPreparation<'_> {
    /// Submits the checked operation once, preserving a local refusal.
    ///
    /// # Errors
    /// A backend error after submission leaves the outcome uncertain.
    pub async fn submit(self) -> Result<WriteResult> {
        match self {
            Self::Ready(request) => request.await,
            Self::PreconditionFailed { current_version } => {
                Ok(WriteResult::PreconditionFailed { current_version })
            }
        }
    }
}

/// Metadata about a stored object.
///
/// Per architecture docs: must include `last_modified` and `etag`.
#[derive(Debug, Clone)]
pub struct ObjectMeta {
    /// Object path (key).
    pub path: String,
    /// Object size in bytes.
    pub size: u64,
    /// Object version token for CAS operations.
    ///
    /// This is an opaque string that backends interpret:
    /// - GCS: Numeric generation as string
    /// - S3: `ETag` or version ID
    /// - Azure: `ETag`
    pub version: String,
    /// Last modification timestamp.
    pub last_modified: Option<DateTime<Utc>>,
    /// Entity tag for cache validation.
    pub etag: Option<String>,
}

/// One bounded, lexicographically ordered page of object metadata.
#[derive(Debug, Clone)]
pub struct ListPage {
    /// Objects in strictly increasing path order.
    pub objects: Vec<ObjectMeta>,
    /// Exclusive path cursor for the next page.
    ///
    /// A full page carries a cursor even when it was the final page. In that
    /// exact-multiple case, the following request returns an empty page with no
    /// cursor and establishes exhaustion without reading ahead.
    pub next_start_after: Option<String>,
}

impl ListPage {
    fn empty() -> Self {
        Self {
            objects: Vec::new(),
            next_start_after: None,
        }
    }
}

/// Backing ownership reported by the adapter that produced a range response.
///
/// This is a trusted adapter contract, not an inference from the visible length.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BytesBackingOwnership {
    /// The adapter cannot establish the backing's ownership or capacity.
    Unknown,
    /// A shared handle originating in backend storage, even after object deletion.
    BackendOriginShared {
        /// Visible span held by this response; not its backing capacity.
        held_len: usize,
    },
    /// The adapter allocated the backing for this request.
    NewRequestOwned {
        /// Capacity observed at the backing allocation site.
        actual_capacity: usize,
    },
    /// The adapter copied bytes into a backing allocated for this request.
    CopiedRequestOwned {
        /// Capacity observed at the copy's allocation site.
        actual_capacity: usize,
    },
}

/// A range response paired with its adapter's backing-ownership statement.
#[derive(Debug)]
pub struct ClassifiedBytes {
    /// The exact returned range.
    pub bytes: Bytes,
    /// The ownership statement for this response's backing.
    pub ownership: BytesBackingOwnership,
}

/// Storage backend trait for object storage.
///
/// All storage backends (GCS, S3, memory) implement this trait.
/// The contract is designed for cloud object storage semantics.
#[async_trait]
pub trait StorageBackend: Send + Sync + std::any::Any {
    /// Whether versions from body-bound reads identify the exact atomic
    /// `MatchesVersion` predicate and can never match again after replacement,
    /// deletion, or restoration of the same bytes at the same key.
    ///
    /// Distinct returned versions must mean distinct effective CAS predicates.
    /// In particular, a version identifier accompanying a reusable `If-Match`
    /// `ETag` does not qualify. Wrappers must preserve the guarantee end to end.
    fn has_non_reusable_version_cas(&self) -> bool {
        false
    }

    /// Whether a success reply to [`Self::put`] proves that the provider stored
    /// exactly the given bytes, for example because it checked a signed hash of
    /// the body. Wrappers must pass the answer on only if they do not change bodies.
    fn verifies_put_body(&self) -> bool {
        false
    }

    /// Matches an effective signed, path-style R2 endpoint and bucket with bounded listing.
    /// This identifies adapter configuration only. It supplies no bucket policy evidence.
    fn matches_r2_authority(&self, _endpoint: &str, _bucket: &str) -> bool {
        false
    }

    /// Reads entire object.
    ///
    /// Returns `Error::NotFound` if object doesn't exist.
    async fn get(&self, path: &str) -> Result<Bytes>;

    /// Reads a complete bounded object and the metadata identifying those bytes.
    ///
    /// Adapters must bind content and metadata from one response or snapshot.
    /// The default fails closed: separate HEAD and GET calls cannot establish
    /// this on stores that reuse opaque version tokens, such as content `ETags`.
    /// Adapters declining this operation must return [`Error::UnsupportedOperation`]
    /// with operation `get_bounded_with_meta`; other read errors are not fallbacks.
    /// A later CAS must still match the returned opaque version; this read does
    /// not promise that the object remains current after it returns.
    ///
    /// Returns unsupported-backend, not-found, size-bound, or storage errors.
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        let _ = (path, max_bytes);
        Err(Error::UnsupportedOperation {
            operation: "get_bounded_with_meta",
        })
    }

    /// Reads a byte range from an object.
    ///
    /// Returns `Error::InvalidInput` if start > object length.
    /// Returns `Error::InvalidInput` if end < start.
    /// Clamps end to object length if end > length.
    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes>;

    /// Reads a complete bounded object with the exact provider identity for
    /// a later conditional range read. The version can differ from the CAS
    /// token returned by HEAD. Adapters must bind it to the same response as
    /// the bytes and include a strong `ETag`.
    async fn get_bounded_for_conditional_range(
        &self,
        _path: &str,
        _max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        Err(Error::UnsupportedOperation {
            operation: "get_bounded_for_conditional_range",
        })
    }

    /// Reads an exact nonempty range of the current object identified by a
    /// prior `get_bounded_for_conditional_range` call. The adapter must check the range, length,
    /// size, version and `ETag` against the request and captured metadata.
    /// Changed or missing objects fail without returning bytes.
    async fn get_range_if_match(
        &self,
        _path: &str,
        _range: Range<u64>,
        _expected: &ObjectMeta,
    ) -> Result<Bytes> {
        Err(Error::UnsupportedOperation {
            operation: "get_range_if_match",
        })
    }

    /// Reads a range with an explicit backing-ownership statement.
    ///
    /// Existing adapters preserve their range behavior and report unknown
    /// ownership. A bounded consumer must reject unknown ownership before use.
    /// Adapters reporting owned capacity must observe it at the allocation site;
    /// the returned length alone does not establish that capacity.
    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<ClassifiedBytes> {
        Ok(ClassifiedBytes {
            bytes: self.get_range(path, range).await?,
            ownership: BytesBackingOwnership::Unknown,
        })
    }

    /// Writes with optional precondition.
    ///
    /// Returns `WriteResult::PreconditionFailed` if precondition not met.
    /// Never returns error for precondition failure - that's a normal result.
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult>;

    /// Checks a write without submitting it. A wrapper may validate its
    /// binding first, then prepare the same operation on its inner backend.
    /// The provider still enforces the condition at the point of the write.
    /// The default defers the entire PUT, so unmodified providers remain
    /// conservative about errors once submission begins.
    ///
    /// # Errors
    /// Return an error only if the PUT has definitely not been submitted.
    async fn prepare_put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<PutPreparation<'_>> {
        let path = path.to_owned();
        Ok(PutPreparation::Ready(Box::pin(async move {
            self.put(&path, data, precondition).await
        })))
    }

    /// Deletes an object.
    ///
    /// Succeeds even if object doesn't exist (idempotent).
    async fn delete(&self, path: &str) -> Result<()>;

    /// Lists objects with the given prefix.
    ///
    /// Returns empty vec if no objects match.
    ///
    /// **Ordering**: Results are returned in arbitrary order that may vary between
    /// backends and invocations. Callers requiring deterministic order should sort
    /// the results (e.g., by `path` or `last_modified`).
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>>;

    /// Lists one bounded page under `prefix`, starting strictly after
    /// `start_after` in lexicographic path order.
    ///
    /// Implementations must return at most `limit` objects. A full page returns
    /// the final path as [`ListPage::next_start_after`]; a short page proves
    /// exhaustion and returns no cursor. A zero limit performs no listing and
    /// returns an empty exhausted page.
    ///
    /// The default deliberately fails closed. Falling back to [`Self::list`]
    /// would make a nominally bounded scan enumerate the entire prefix.
    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        validate_page_cursor(prefix, start_after)?;
        if limit == 0 {
            return Ok(ListPage::empty());
        }
        let _ = (prefix, start_after);
        Err(Error::storage(
            "bounded ordered listing is not supported by this storage backend",
        ))
    }

    /// Gets object metadata without reading content.
    ///
    /// Returns `None` if object doesn't exist.
    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>>;

    /// Generates a signed URL for direct access.
    ///
    /// Per architecture docs: required for direct client access.
    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String>;
}

fn validate_page_cursor(prefix: &str, start_after: Option<&str>) -> Result<()> {
    let Some(start_after) = start_after else {
        return Ok(());
    };
    let boundary = if prefix.is_empty() || prefix.ends_with('/') {
        prefix.to_string()
    } else {
        format!("{prefix}/")
    };
    if !prefix.is_empty() && start_after != prefix && !start_after.starts_with(&boundary) {
        return Err(Error::InvalidInput(format!(
            "list cursor '{start_after}' is outside prefix '{prefix}'"
        )));
    }
    Ok(())
}

fn validate_ordered_page(
    prefix: &str,
    start_after: Option<&str>,
    limit: usize,
    objects: &[ObjectMeta],
) -> Result<()> {
    if objects.len() > limit {
        return Err(Error::storage(format!(
            "bounded list for '{prefix}' returned {} objects for limit {limit}",
            objects.len()
        )));
    }
    if let (Some(start_after), Some(first)) = (start_after, objects.first())
        && first.path.as_str() <= start_after
    {
        return Err(Error::storage(format!(
            "bounded list for '{prefix}' returned non-exclusive path '{}' after '{start_after}'",
            first.path
        )));
    }
    if let Some((left, right)) = objects.windows(2).find_map(|window| match window {
        [left, right] if left.path >= right.path => Some((left, right)),
        _ => None,
    }) {
        return Err(Error::storage(format!(
            "bounded list for '{prefix}' was not strictly ordered: '{}' then '{}'",
            left.path, right.path
        )));
    }
    Ok(())
}

fn next_start_after(objects: &[ObjectMeta], limit: usize) -> Option<String> {
    if objects.len() == limit {
        objects.last().map(|meta| meta.path.clone())
    } else {
        None
    }
}

/// In-memory storage backend for testing.
///
/// Thread-safe via `RwLock`. Not suitable for production.
/// Uses numeric versions internally (stored as strings) to simulate GCS-like behavior.
#[derive(Debug, Default)]
pub struct MemoryBackend {
    objects: Arc<RwLock<BTreeMap<String, StoredObject>>>,
    next_version: Arc<AtomicI64>,
}

#[derive(Debug, Clone)]
struct StoredObject {
    data: Bytes,
    /// Numeric version stored as i64 internally, exposed as String via API.
    version: i64,
    last_modified: DateTime<Utc>,
}

impl StoredObject {
    fn metadata(&self, path: &str) -> ObjectMeta {
        ObjectMeta {
            path: path.to_string(),
            size: self.data.len() as u64,
            version: self.version.to_string(),
            last_modified: Some(self.last_modified),
            etag: Some(format!("\"{}\"", self.version)),
        }
    }
}

impl MemoryBackend {
    /// Creates a new empty memory backend.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn delete_if_versions_match(
        &self,
        path: &str,
        version: &str,
        lease: (&str, &str),
        witnesses: &[(String, Option<&str>)],
    ) -> Result<bool> {
        let mut objects = self.objects.write().map_err(|_| Error::Internal {
            message: "lock poisoned".into(),
        })?;
        let matches = |path: &str, version: Option<&str>| match (objects.get(path), version) {
            (Some(object), Some(version)) => version == object.version.to_string(),
            (None, None) => true,
            _ => false,
        };
        if !matches(path, Some(version))
            || !matches(lease.0, Some(lease.1))
            || !witnesses
                .iter()
                .all(|(path, version)| matches(path, *version))
        {
            return Ok(false);
        }
        let Some(lock) = objects.get(lease.0) else {
            return Ok(false);
        };
        let lock: crate::lock::LockInfo = serde_json::from_slice(&lock.data).map_err(|error| {
            Error::InvalidInput(format!("invalid memory delete lease: {error}"))
        })?;
        if lock.is_expired() {
            return Ok(false);
        }
        Ok(objects.remove(path).is_some())
    }
}

#[async_trait]
impl StorageBackend for MemoryBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        true
    }

    fn verifies_put_body(&self) -> bool {
        true
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        let object = self
            .objects
            .read()
            .map_err(|_| Error::Internal {
                message: "lock poisoned".into(),
            })?
            .get(path)
            .cloned();
        let object = object.ok_or_else(|| Error::NotFound(format!("object not found: {path}")))?;
        if object.data.len() > max_bytes {
            return Err(Error::storage("object exceeds bounded read limit"));
        }
        let metadata = object.metadata(path);
        Ok((object.data, metadata))
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<ClassifiedBytes> {
        let bytes = self.get_range(path, range).await?;
        // get_range slices a clone of the stored inventory, without copying.
        Ok(ClassifiedBytes {
            ownership: BytesBackingOwnership::BackendOriginShared {
                held_len: bytes.len(),
            },
            bytes,
        })
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        let objects = self.objects.read().map_err(|_| Error::Internal {
            message: "lock poisoned".into(),
        })?;

        objects
            .get(path)
            .map(|o| o.data.clone())
            .ok_or_else(|| Error::NotFound(format!("object not found: {path}")))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        let data = self.get(path).await?;
        let len = data.len();

        let start = usize::try_from(range.start).unwrap_or(usize::MAX);
        if start > len {
            return Err(Error::InvalidInput(format!(
                "range start {start} exceeds object length {len}"
            )));
        }

        let end = usize::try_from(range.end).unwrap_or(usize::MAX).min(len);
        if end < start {
            return Err(Error::InvalidInput(format!(
                "range end {end} is before start {start}"
            )));
        }
        Ok(data.slice(start..end))
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        let mut objects = self.objects.write().map_err(|_| Error::Internal {
            message: "lock poisoned".into(),
        })?;

        let current = objects.get(path);

        match precondition {
            WritePrecondition::DoesNotExist => {
                if let Some(obj) = current {
                    return Ok(WriteResult::PreconditionFailed {
                        current_version: obj.version.to_string(),
                    });
                }
            }
            WritePrecondition::MatchesVersion(expected) => {
                let expected_num = expected.parse::<i64>().ok();
                match current {
                    Some(obj) if Some(obj.version) != expected_num => {
                        return Ok(WriteResult::PreconditionFailed {
                            current_version: obj.version.to_string(),
                        });
                    }
                    None => {
                        return Ok(WriteResult::PreconditionFailed {
                            current_version: String::new(),
                        });
                    }
                    _ => {}
                }
            }
            WritePrecondition::None => {}
        }

        let new_version = self
            .next_version
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |version| {
                version.checked_add(1)
            })
            .map_err(|_| Error::storage("memory object version exhausted"))?
            + 1;
        objects.insert(
            path.to_string(),
            StoredObject {
                data,
                version: new_version,
                last_modified: crate::wall_clock(),
            },
        );
        drop(objects);

        Ok(WriteResult::Success {
            version: new_version.to_string(),
        })
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.objects
            .write()
            .map_err(|_| Error::Internal {
                message: "lock poisoned".into(),
            })?
            .remove(path);
        Ok(())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let objects = self.objects.read().map_err(|_| Error::Internal {
            message: "lock poisoned".into(),
        })?;

        Ok(objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(path, obj)| ObjectMeta {
                path: path.clone(),
                size: obj.data.len() as u64,
                version: obj.version.to_string(),
                last_modified: Some(obj.last_modified),
                etag: Some(format!("\"{}\"", obj.version)),
            })
            .collect())
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        validate_page_cursor(prefix, start_after)?;
        if limit == 0 {
            return Ok(ListPage::empty());
        }

        let stored = self.objects.read().map_err(|_| Error::Internal {
            message: "lock poisoned".into(),
        })?;
        let lower = start_after.map_or(Bound::Included(prefix), Bound::Excluded);
        let objects = stored
            .range::<str, _>((lower, Bound::Unbounded))
            .take_while(|(path, _)| path.starts_with(prefix))
            .take(limit)
            .map(|(path, obj)| ObjectMeta {
                path: path.clone(),
                size: obj.data.len() as u64,
                version: obj.version.to_string(),
                last_modified: Some(obj.last_modified),
                etag: Some(format!("\"{}\"", obj.version)),
            })
            .collect::<Vec<_>>();
        drop(stored);
        validate_ordered_page(prefix, start_after, limit, &objects)?;

        let next_start_after = next_start_after(&objects, limit);
        Ok(ListPage {
            objects,
            next_start_after,
        })
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        let objects = self.objects.read().map_err(|_| Error::Internal {
            message: "lock poisoned".into(),
        })?;

        Ok(objects.get(path).map(|object| object.metadata(path)))
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        // Mock implementation for testing
        Ok(format!(
            "memory://localhost/{path}?expires={}&signature=mock",
            expiry.as_secs()
        ))
    }
}

#[cfg(test)]
// Advisory lint scope for test code (#331): the allowed pedantic/nursery
// lints conflict with test ergonomics here; production code keeps them active.
#[allow(clippy::manual_let_else, clippy::match_wildcard_for_single_variants)]
mod tests {
    use super::*;

    struct UnclassifiedBackend {
        inner: MemoryBackend,
        range_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl StorageBackend for UnclassifiedBackend {
        async fn get(&self, path: &str) -> Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
            self.range_calls.fetch_add(1, Ordering::Relaxed);
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            condition: WritePrecondition,
        ) -> Result<WriteResult> {
            self.inner.put(path, data, condition).await
        }

        async fn delete(&self, path: &str) -> Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[tokio::test]
    async fn memory_bounded_read_returns_the_observed_version() -> Result<()> {
        let backend = MemoryBackend::new();
        assert!(matches!(
            backend.get_bounded_with_meta("head", 3).await,
            Err(Error::NotFound(_))
        ));
        let data = Bytes::from_static(b"new");
        let WriteResult::Success { version } = backend
            .put("head", data.clone(), WritePrecondition::DoesNotExist)
            .await?
        else {
            panic!("could not seed an empty store");
        };
        assert!(matches!(
            backend.get_bounded_with_meta("head", 2).await,
            Err(Error::Storage { .. })
        ));
        let (bytes, meta) = backend.get_bounded_with_meta("head", 3).await?;
        assert_eq!(bytes, data);
        assert_eq!(meta.size, 3);
        assert_eq!(meta.version, version);
        Ok(())
    }

    #[tokio::test]
    async fn bounded_read_default_does_not_invent_atomic_metadata() -> Result<()> {
        let backend = UnclassifiedBackend {
            inner: MemoryBackend::new(),
            range_calls: std::sync::atomic::AtomicUsize::new(0),
        };
        backend
            .put("head", Bytes::from_static(b"old"), WritePrecondition::None)
            .await?;
        assert!(matches!(
            backend.get_bounded_with_meta("head", 3).await,
            Err(Error::UnsupportedOperation {
                operation: "get_bounded_with_meta"
            })
        ));
        assert_eq!(backend.range_calls.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[tokio::test]
    async fn classified_range_default_never_infers_adapter_ownership() -> Result<()> {
        let backend = Arc::new(UnclassifiedBackend {
            inner: MemoryBackend::new(),
            range_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let scoped = crate::ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        scoped
            .put_raw(
                "value",
                Bytes::from_static(b"abc"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let authority = crate::ScopedAuthorityStore::new(scoped.into());
        let result = authority.get_range_with_ownership("value", 1..9).await?;
        assert_eq!(result.bytes.as_ref(), b"bc");
        assert_eq!(result.ownership, BytesBackingOwnership::Unknown);
        assert_eq!(backend.range_calls.load(Ordering::Relaxed), 1);
        assert!(
            authority
                .get_range_with_ownership("../value", 0..1)
                .await
                .is_err()
        );
        assert_eq!(backend.range_calls.load(Ordering::Relaxed), 1);
        Ok(())
    }

    async fn run_precondition_conformance<B: StorageBackend>(
        backend: &B,
        base_path: &str,
    ) -> Result<()> {
        let path = format!("{base_path}/conformance.txt");

        let first = backend
            .put(&path, Bytes::from("v1"), WritePrecondition::DoesNotExist)
            .await?;
        let first_version = match first {
            WriteResult::Success { version } => version,
            WriteResult::PreconditionFailed { .. } => {
                panic!("first DoesNotExist write must succeed")
            }
        };
        assert!(!first_version.is_empty(), "version token must be non-empty");

        let duplicate = backend
            .put(
                &path,
                Bytes::from("v1-duplicate"),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        match duplicate {
            WriteResult::PreconditionFailed { current_version } => {
                assert_eq!(current_version, first_version);
            }
            WriteResult::Success { .. } => panic!("second DoesNotExist write must fail"),
        }

        let second = backend
            .put(
                &path,
                Bytes::from("v2"),
                WritePrecondition::MatchesVersion(first_version.clone()),
            )
            .await?;
        let second_version = match second {
            WriteResult::Success { version } => version,
            WriteResult::PreconditionFailed { .. } => {
                panic!("MatchesVersion with current token must succeed")
            }
        };
        assert_ne!(
            first_version, second_version,
            "version token must advance on successful conditional write"
        );

        let stale = backend
            .put(
                &path,
                Bytes::from("v3"),
                WritePrecondition::MatchesVersion(first_version),
            )
            .await?;
        match stale {
            WriteResult::PreconditionFailed { current_version } => {
                assert_eq!(current_version, second_version);
            }
            WriteResult::Success { .. } => panic!("stale MatchesVersion must fail"),
        }

        let meta = backend
            .head(&path)
            .await?
            .expect("conformance object should exist");
        assert_eq!(meta.version, second_version);
        assert!(
            !meta.version.is_empty(),
            "head version token must be non-empty"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_memory_backend_roundtrip() {
        let backend = MemoryBackend::new();
        let data = Bytes::from("hello world");

        let result = backend
            .put("test/file.txt", data.clone(), WritePrecondition::None)
            .await
            .expect("put should succeed");

        assert!(matches!(result, WriteResult::Success { ref version } if version == "1"));

        let retrieved = backend
            .get("test/file.txt")
            .await
            .expect("get should succeed");
        assert_eq!(retrieved, data);
    }

    #[tokio::test]
    async fn test_object_meta_has_required_fields() {
        let backend = MemoryBackend::new();
        backend
            .put("test.txt", Bytes::from("data"), WritePrecondition::None)
            .await
            .expect("put should succeed");

        let meta = backend
            .head("test.txt")
            .await
            .expect("head should succeed")
            .expect("object should exist");

        // Required by architecture contract
        assert_eq!(meta.path, "test.txt");
        assert_eq!(meta.size, 4);
        assert!(!meta.version.is_empty(), "must have version");
        assert!(meta.last_modified.is_some(), "must have last_modified");
        assert!(meta.etag.is_some(), "must have etag");
    }

    #[tokio::test]
    async fn test_get_range_valid() {
        let backend = MemoryBackend::new();
        backend
            .put(
                "test.txt",
                Bytes::from("hello world"),
                WritePrecondition::None,
            )
            .await
            .expect("put should succeed");

        let result = backend
            .get_range("test.txt", 0..5)
            .await
            .expect("should succeed");
        assert_eq!(result, Bytes::from("hello"));
    }

    #[tokio::test]
    async fn test_get_range_clamps_end() {
        let backend = MemoryBackend::new();
        backend
            .put("test.txt", Bytes::from("hello"), WritePrecondition::None)
            .await
            .expect("put should succeed");

        // End beyond length should clamp, not panic
        let result = backend
            .get_range("test.txt", 0..100)
            .await
            .expect("should succeed");
        assert_eq!(result, Bytes::from("hello"));
    }

    #[tokio::test]
    async fn test_get_range_invalid_start() {
        let backend = MemoryBackend::new();
        backend
            .put("test.txt", Bytes::from("hello"), WritePrecondition::None)
            .await
            .expect("put should succeed");

        // Start beyond length should error, not panic
        let result = backend.get_range("test.txt", 100..200).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    // The reversed range is the point of this test: get_range must reject
    // end-before-start as an error instead of panicking.
    #[allow(clippy::reversed_empty_ranges)]
    async fn test_get_range_invalid_end_before_start() {
        let backend = MemoryBackend::new();
        backend
            .put(
                "test.txt",
                Bytes::from("hello world"),
                WritePrecondition::None,
            )
            .await
            .expect("put should succeed");

        // End before start should error, not panic
        let result = backend.get_range("test.txt", 8..2).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_signed_url_generation() {
        let backend = MemoryBackend::new();
        backend
            .put("test.txt", Bytes::from("data"), WritePrecondition::None)
            .await
            .expect("put should succeed");

        let url = backend
            .signed_url("test.txt", Duration::from_hours(1))
            .await
            .expect("signed_url should succeed");

        // Memory backend returns mock URL
        assert!(url.contains("test.txt"));
        assert!(url.contains("expires="));
    }

    #[tokio::test]
    async fn test_precondition_does_not_exist() {
        let backend = MemoryBackend::new();

        // First write with DoesNotExist should succeed
        let result = backend
            .put(
                "new.txt",
                Bytes::from("data"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("should succeed");
        assert!(matches!(result, WriteResult::Success { .. }));

        // Second write with DoesNotExist should fail
        let result = backend
            .put(
                "new.txt",
                Bytes::from("data2"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("should succeed");
        assert!(matches!(result, WriteResult::PreconditionFailed { .. }));
    }

    #[tokio::test]
    async fn test_precondition_matches_version() {
        let backend = MemoryBackend::new();

        // Create object
        let result = backend
            .put("gen.txt", Bytes::from("v1"), WritePrecondition::None)
            .await
            .expect("should succeed");
        let first_version = match result {
            WriteResult::Success { version } => version,
            _ => panic!("expected success"),
        };

        // Update with correct version should succeed
        let result = backend
            .put(
                "gen.txt",
                Bytes::from("v2"),
                WritePrecondition::MatchesVersion(first_version.clone()),
            )
            .await
            .expect("should succeed");
        assert!(matches!(result, WriteResult::Success { .. }));

        // Update with stale version should fail
        let result = backend
            .put(
                "gen.txt",
                Bytes::from("v3"),
                WritePrecondition::MatchesVersion(first_version),
            )
            .await
            .expect("should succeed");
        assert!(matches!(result, WriteResult::PreconditionFailed { .. }));
    }

    #[tokio::test]
    async fn test_list_with_prefix() {
        let backend = MemoryBackend::new();

        backend
            .put("a/1.txt", Bytes::from("a1"), WritePrecondition::None)
            .await
            .unwrap();
        backend
            .put("a/2.txt", Bytes::from("a2"), WritePrecondition::None)
            .await
            .unwrap();
        backend
            .put("b/1.txt", Bytes::from("b1"), WritePrecondition::None)
            .await
            .unwrap();

        let list_a = backend.list("a/").await.expect("should succeed");
        assert_eq!(list_a.len(), 2);

        let list_b = backend.list("b/").await.expect("should succeed");
        assert_eq!(list_b.len(), 1);
    }

    #[tokio::test]
    async fn test_list_page_is_exclusive_and_exact_multiples_end_empty() {
        let backend = MemoryBackend::new();
        for index in 0..6 {
            backend
                .put(
                    &format!("ledger/evt-{index:02}.json"),
                    Bytes::from_static(b"event"),
                    WritePrecondition::None,
                )
                .await
                .expect("seed page object");
        }

        let first = backend
            .list_page("ledger/", None, 3)
            .await
            .expect("first page");
        let first_paths: Vec<&str> = first
            .objects
            .iter()
            .map(|meta| meta.path.as_str())
            .collect();
        assert_eq!(
            first_paths,
            [
                "ledger/evt-00.json",
                "ledger/evt-01.json",
                "ledger/evt-02.json"
            ]
        );
        assert_eq!(
            first.next_start_after.as_deref(),
            Some("ledger/evt-02.json")
        );

        let second = backend
            .list_page("ledger/", first.next_start_after.as_deref(), 3)
            .await
            .expect("second page");
        let second_paths: Vec<&str> = second
            .objects
            .iter()
            .map(|meta| meta.path.as_str())
            .collect();
        assert_eq!(
            second_paths,
            [
                "ledger/evt-03.json",
                "ledger/evt-04.json",
                "ledger/evt-05.json"
            ]
        );
        assert_eq!(
            second.next_start_after.as_deref(),
            Some("ledger/evt-05.json")
        );

        let exhausted = backend
            .list_page("ledger/", second.next_start_after.as_deref(), 3)
            .await
            .expect("exhaustion page");
        assert!(exhausted.objects.is_empty());
        assert!(exhausted.next_start_after.is_none());
    }

    #[tokio::test]
    async fn test_delete() {
        let backend = MemoryBackend::new();

        backend
            .put("del.txt", Bytes::from("data"), WritePrecondition::None)
            .await
            .unwrap();
        assert!(backend.head("del.txt").await.unwrap().is_some());

        backend.delete("del.txt").await.expect("should succeed");
        assert!(backend.head("del.txt").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_memory_backend_precondition_conformance_harness() {
        let backend = MemoryBackend::new();
        run_precondition_conformance(&backend, "memory")
            .await
            .expect("memory backend must satisfy precondition conformance");
    }
}
