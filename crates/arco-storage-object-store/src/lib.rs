//! Provider-neutral adapter from `object_store` to Arco storage contracts.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "qualification-range-phases")]
use arco_core::storage::qualification_range::{CONDITIONAL_GET, Phase, mark};
use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use http::Method;
use object_store::path::Path as ObjectStorePath;
use object_store::signer::Signer as ObjectStoreSigner;
use object_store::{
    DynObjectStore, GetOptions, GetRange, GetResult, ObjectStoreExt, PutMode, PutOptions,
    RetryConfig, UpdateVersion,
};

/// Returns an upstream request policy with automatic retries disabled.
///
/// Provider adapters use this policy so a response loss after a conditional
/// write is surfaced to Arco as a transport error. The state kernel can then
/// reconcile the authority object instead of receiving a retry-derived
/// precondition result that hides whether the original write landed.
#[must_use]
pub fn no_automatic_request_retries() -> RetryConfig {
    RetryConfig {
        max_retries: 0,
        ..RetryConfig::default()
    }
}

/// Provider-neutral adapter from an [`object_store::ObjectStore`] to Arco's
/// storage interface.
///
/// Cloud-specific crates construct the underlying store and signer. This
/// adapter owns only protocol translation: opaque version tokens, conditional
/// writes, range validation, bounded listing, metadata, and signed URLs.
#[derive(Debug, Clone)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent provider options, each set by its own builder method"
)]
pub struct ObjectStoreBackend {
    store: Arc<DynObjectStore>,
    conditional_write_store: Arc<DynObjectStore>,
    signer: Option<Arc<dyn ObjectStoreSigner>>,
    ordered_listing: bool,
    etag_version_tokens: bool,
    generation_preconditions: bool,
    conditional_request_conflicts: bool,
}

impl ObjectStoreBackend {
    /// Creates an adapter with a distinct client for conditional writes.
    ///
    /// Provider crates use a normally retrying `store` for reads and legacy
    /// operations, and a single-attempt `conditional_write_store` for
    /// create-if-absent and exact-version replacement. The caller must disable
    /// automatic request retries on `conditional_write_store`; this adapter
    /// deliberately cannot infer the upstream client's retry policy.
    #[must_use]
    pub fn new_with_conditional_write_store(
        store: Arc<DynObjectStore>,
        conditional_write_store: Arc<DynObjectStore>,
        signer: Option<Arc<dyn ObjectStoreSigner>>,
    ) -> Self {
        Self {
            store,
            conditional_write_store,
            signer,
            ordered_listing: false,
            etag_version_tokens: false,
            generation_preconditions: false,
            conditional_request_conflicts: false,
        }
    }

    /// Creates an ordered-listing adapter with a distinct client for
    /// conditional writes.
    ///
    /// The caller must disable automatic request retries on
    /// `conditional_write_store`; this adapter deliberately cannot infer the
    /// upstream client's retry policy.
    #[must_use]
    pub fn new_with_ordered_listing_and_conditional_write_store(
        store: Arc<DynObjectStore>,
        conditional_write_store: Arc<DynObjectStore>,
        signer: Option<Arc<dyn ObjectStoreSigner>>,
    ) -> Self {
        Self {
            store,
            conditional_write_store,
            signer,
            ordered_listing: true,
            etag_version_tokens: false,
            generation_preconditions: false,
            conditional_request_conflicts: false,
        }
    }

    /// Returns whether bounded ordered listing is enabled for this adapter.
    #[must_use]
    pub const fn ordered_listing_enabled(&self) -> bool {
        self.ordered_listing
    }

    /// Uses `ETags` as version identity for stores without readable object versions.
    ///
    /// R2 returns a version ID on PUT but omits it on HEAD and listing. Its
    /// conditional writes use `ETags`, so all returned tokens must omit that ID.
    #[must_use]
    pub const fn with_etag_version_tokens(mut self) -> Self {
        self.etag_version_tokens = true;
        self
    }

    /// Matches compare-and-swap tokens against numeric object generations.
    ///
    /// Use this for stores whose conditional writes compare the token's
    /// version with an object generation, such as Google Cloud Storage's
    /// `x-goog-if-generation-match`. Generations are positive signed 64-bit
    /// integers. Such a store treats `0` as create-if-absent, and GCS is
    /// expected to refuse a value that is not a 64-bit integer as a bad
    /// request (400) rather than a failed precondition (412). A token whose
    /// version is missing or is not a positive signed 64-bit integer in
    /// canonical decimal form cannot match any object, so the adapter reports
    /// it as a failed precondition with the current version read back,
    /// without sending the write. Token encoding is unchanged.
    #[must_use]
    pub const fn with_generation_preconditions(mut self) -> Self {
        self.generation_preconditions = true;
        self
    }

    /// Reports a 409 Conflict on a compare-and-swap write as a failed
    /// precondition.
    ///
    /// Use this for S3 and S3-compatible stores. S3 can answer concurrent
    /// `If-Match` writes with `409 ConditionalRequestConflict` rather than
    /// 412, and the write was not applied. The adapter reads the current
    /// version back as it does after a 412. When the store refused every
    /// writer, that is the version the caller expected, and the caller can
    /// retry. Without this option such a 409 is a storage error, because other
    /// stores send it for states that refuse every write, such as a lease or
    /// an immutability policy on an Azure blob.
    #[must_use]
    pub const fn with_conditional_request_conflicts(mut self) -> Self {
        self.conditional_request_conflicts = true;
        self
    }

    /// Reports a conditional write that was not applied, with the object's
    /// current version read back, or an empty version when it is absent.
    async fn precondition_failed(&self, path: &str) -> Result<WriteResult> {
        let current_version = self
            .head(path)
            .await?
            .map_or_else(String::new, |meta| meta.version);
        Ok(WriteResult::PreconditionFailed { current_version })
    }
}

/// Extracts a non-null provider version from an adapter-issued version token.
///
/// This requires the structured token issued by this adapter. Legacy raw tokens
/// and `ETag`-only identity cannot authorize an exact-incarnation operation.
#[must_use]
pub fn exact_provider_version(token: &str) -> Option<String> {
    serde_json::from_str::<VersionToken>(token)
        .ok()?
        .version
        .filter(|version| !matches!(version.trim(), "" | "null"))
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct VersionToken {
    e_tag: Option<String>,
    version: Option<String>,
}

impl VersionToken {
    fn from_parts(e_tag: Option<String>, version: Option<String>) -> Self {
        Self { e_tag, version }
    }

    fn to_update_version(&self) -> UpdateVersion {
        UpdateVersion {
            e_tag: self.e_tag.clone(),
            version: self.version.clone(),
        }
    }

    fn encode(&self) -> String {
        match serde_json::to_string(self) {
            Ok(encoded) => encoded,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "failed to serialize version token; falling back to raw version"
                );
                self.version.clone().unwrap_or_default()
            }
        }
    }

    fn decode(token: &str) -> Self {
        let token = token.trim();
        if token.is_empty() {
            return Self::from_parts(None, None);
        }
        serde_json::from_str::<Self>(token)
            .unwrap_or_else(|_| Self::from_parts(None, Some(token.to_string())))
    }
}

fn map_object_store_error(error: object_store::Error) -> Error {
    match error {
        object_store::Error::NotFound { path, .. } => Error::NotFound(path),
        object_store::Error::InvalidPath { source } => {
            Error::InvalidInput(format!("invalid object store path: {source}"))
        }
        error @ object_store::Error::PermissionDenied { .. } => {
            Error::storage_with_source("permission denied".to_string(), error)
        }
        error @ object_store::Error::Unauthenticated { .. } => {
            Error::storage_with_source("unauthenticated".to_string(), error)
        }
        error => Error::storage_with_source("object store error".to_string(), error),
    }
}

/// Returns whether a failed conditional write lost its precondition.
///
/// Every error classified here means the provider did not apply the write,
/// so the caller receives a typed loser with the current version read back.
/// `conflicts_lose` adds a 409 on a compare-and-swap write; see
/// [`ObjectStoreBackend::with_conditional_request_conflicts`].
fn is_write_precondition_failure(
    precondition: &WritePrecondition,
    error: &object_store::Error,
    conflicts_lose: bool,
) -> bool {
    match precondition {
        WritePrecondition::None => false,
        WritePrecondition::DoesNotExist => matches!(
            error,
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }
        ),
        WritePrecondition::MatchesVersion(_) => match error {
            // 412, or 404 for a missing object.
            object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. } => true,
            // 409, which S3 can send to concurrent `If-Match` writes
            // (`ConditionalRequestConflict`). The write was not applied, and
            // the version read back stays correct even if every racer lost.
            object_store::Error::AlreadyExists { .. } => conflicts_lose,
            object_store::Error::Generic { source, .. } => {
                let message = source.to_string();
                message.contains("ETag required for conditional update")
                    || message.contains("ETag required for conditional put")
                    || message.contains("MissingETag")
            }
            _ => false,
        },
    }
}

/// Returns whether `version` can name an object generation: a positive
/// signed 64-bit integer in the canonical decimal form that stores issue,
/// with no sign and no leading zeros.
fn is_object_generation(version: &str) -> bool {
    version.bytes().all(|byte| byte.is_ascii_digit())
        && !version.starts_with('0')
        && version.parse::<i64>().is_ok()
}

fn object_store_meta_to_meta(
    meta: object_store::ObjectMeta,
    etag_version_tokens: bool,
) -> ObjectMeta {
    let version = VersionToken::from_parts(
        meta.e_tag.clone(),
        meta.version.filter(|_| !etag_version_tokens),
    )
    .encode();
    ObjectMeta {
        path: meta.location.to_string(),
        size: meta.size,
        version,
        last_modified: Some(meta.last_modified),
        etag: meta.e_tag,
    }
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

/// Bound allocation and body collection even if an upstream stream ignores Range.
async fn collect_range(result: GetResult, requested: Range<u64>) -> Result<Bytes> {
    let expected = requested.start..requested.end.min(result.meta.size);
    if expected.end < expected.start || result.range != expected {
        return Err(Error::storage("upstream returned a different byte range"));
    }
    let length = usize::try_from(expected.end - expected.start)
        .map_err(|_| Error::storage("upstream byte range exceeds addressable memory"))?;
    let mut bytes = Vec::new();
    let mut stream = result.into_stream();
    while let Some(chunk) = stream.try_next().await.map_err(map_object_store_error)? {
        if chunk.len() > length - bytes.len() {
            return Err(Error::storage(
                "upstream range body exceeds requested length",
            ));
        }
        let needed = bytes.len() + chunk.len();
        if needed > bytes.capacity() {
            // Metadata alone must not allocate; growth follows received bytes and stays in range.
            let capacity = bytes.capacity().saturating_mul(2).max(needed).min(length);
            bytes
                .try_reserve_exact(capacity - bytes.len())
                .map_err(|error| {
                    Error::storage_with_source("bounded range allocation failed", error)
                })?;
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != length {
        return Err(Error::storage(
            "upstream range body is shorter than its metadata",
        ));
    }
    Ok(bytes.into())
}

fn strong_etag(etag: Option<&str>) -> Option<&str> {
    etag.filter(|tag| {
        !tag.is_empty()
            && !tag.starts_with("W/")
            && !tag
                .bytes()
                .any(|byte| byte <= b' ' || matches!(byte, b'*' | b','))
    })
}

enum BoundedReadVersion {
    Default,
    ConditionalRange,
    Generation,
}

impl ObjectStoreBackend {
    /// Reads a complete bounded object and its generation-match token from one GET.
    ///
    /// `ObjectMeta::version` can be passed to [`WritePrecondition::MatchesVersion`].
    ///
    /// # Errors
    ///
    /// Requires [`Self::with_generation_preconditions`]. Returns an error if
    /// the object is missing, the GET fails, the size bound is exceeded, or
    /// the response lacks a valid positive object generation.
    pub async fn get_bounded_with_generation(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        if !self.generation_preconditions {
            return Err(Error::UnsupportedOperation {
                operation: "get_bounded_with_generation",
            });
        }
        self.read_bounded(path, max_bytes, BoundedReadVersion::Generation)
            .await
    }

    async fn read_bounded(
        &self,
        path: &str,
        max_bytes: usize,
        version: BoundedReadVersion,
    ) -> Result<(Bytes, ObjectMeta)> {
        let result = self
            .store
            .get(&ObjectStorePath::from(path))
            .await
            .map_err(map_object_store_error)?;
        let max_bytes = u64::try_from(max_bytes).unwrap_or(u64::MAX);
        if result.meta.size > max_bytes {
            return Err(Error::storage("object exceeds bounded read limit"));
        }
        if matches!(version, BoundedReadVersion::Generation)
            && !result
                .meta
                .version
                .as_deref()
                .is_some_and(is_object_generation)
        {
            return Err(Error::storage(
                "bounded object read has no valid generation",
            ));
        }
        let meta = object_store_meta_to_meta(
            result.meta.clone(),
            self.etag_version_tokens && matches!(version, BoundedReadVersion::Default),
        );
        let etag = meta.etag.as_deref();
        if etag.is_none_or(str::is_empty) {
            return Err(Error::storage("bounded object read has no ETag"));
        }
        if matches!(version, BoundedReadVersion::ConditionalRange) && strong_etag(etag).is_none() {
            return Err(Error::storage("conditional read requires a strong ETag"));
        }
        let bytes = collect_range(result, 0..max_bytes).await?;
        Ok((bytes, meta))
    }
}

#[async_trait]
impl StorageBackend for ObjectStoreBackend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.read_bounded(path, max_bytes, BoundedReadVersion::Default)
            .await
    }

    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.read_bounded(path, max_bytes, BoundedReadVersion::ConditionalRange)
            .await
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        let location = ObjectStorePath::from(path);
        let result = self
            .store
            .get(&location)
            .await
            .map_err(map_object_store_error)?;
        result.bytes().await.map_err(map_object_store_error)
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        if range.start < range.end {
            let options = GetOptions {
                range: Some(GetRange::Bounded(range.clone())),
                ..Default::default()
            };
            match self
                .store
                .get_opts(&ObjectStorePath::from(path), options)
                .await
            {
                Ok(result) => return collect_range(result, range).await,
                Err(error @ object_store::Error::NotFound { .. }) => {
                    return Err(map_object_store_error(error));
                }
                Err(error) => {
                    // Native range requests reject EOF/empty objects; Arco accepts empty ranges.
                    let Some(meta) = self.head(path).await? else {
                        return Err(Error::NotFound(format!("object not found: {path}")));
                    };
                    if range.start == meta.size {
                        return Ok(Bytes::new());
                    }
                    if range.start > meta.size {
                        return Err(Error::InvalidInput(format!(
                            "range start {} exceeds object length {}",
                            range.start, meta.size
                        )));
                    }
                    return Err(map_object_store_error(error));
                }
            }
        }
        let meta = self
            .head(path)
            .await?
            .ok_or_else(|| Error::NotFound(format!("object not found: {path}")))?;
        if range.start > range.end.min(meta.size) {
            return Err(Error::InvalidInput(format!(
                "invalid range {range:?} for object length {}",
                meta.size
            )));
        }
        Ok(Bytes::new())
    }

    async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> Result<Bytes> {
        let mismatch = || Error::PreconditionFailed {
            message: "conditional range object identity changed".into(),
        };
        let etag = strong_etag(expected.etag.as_deref()).ok_or_else(mismatch)?;
        if expected.path != path || range.start >= range.end || range.end > expected.size {
            return Err(Error::InvalidInput("invalid conditional range".into()));
        }
        // Read the current object so a newer version does not silently select old bytes.
        let location = ObjectStorePath::from(path);
        let read = self.store.get_opts(
            &location,
            GetOptions {
                if_match: Some(etag.into()),
                range: Some(GetRange::Bounded(range.clone())),
                ..Default::default()
            },
        );
        #[cfg(feature = "qualification-range-phases")]
        let read = CONDITIONAL_GET.scope((), read);
        let result = read.await.map_err(|error| match error {
            object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. } => {
                mismatch()
            }
            error => map_object_store_error(error),
        })?;
        let actual = object_store_meta_to_meta(result.meta.clone(), false);
        if actual.path != path
            || actual.size != expected.size
            || actual.version != expected.version
            || actual.etag != expected.etag
            || result.range != range
        {
            return Err(mismatch());
        }
        let body = collect_range(result, range);
        #[cfg(feature = "qualification-range-phases")]
        let body = async {
            mark(Phase::BodyBegin);
            let bytes = body.await?;
            mark(Phase::BodyEnd);
            Ok(bytes)
        };
        body.await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        let location = ObjectStorePath::from(path);
        let options = match &precondition {
            WritePrecondition::DoesNotExist => PutOptions::from(PutMode::Create),
            WritePrecondition::MatchesVersion(token) => {
                let version = VersionToken::decode(token).to_update_version();
                if self.generation_preconditions
                    && !version.version.as_deref().is_some_and(is_object_generation)
                {
                    // No object can have this generation. Sending it risks a
                    // bad-request error, and `0` would create a missing object.
                    return self.precondition_failed(path).await;
                }
                PutOptions::from(PutMode::Update(version))
            }
            WritePrecondition::None => PutOptions::default(),
        };
        let write_store = match &precondition {
            WritePrecondition::None => &self.store,
            WritePrecondition::DoesNotExist | WritePrecondition::MatchesVersion(_) => {
                &self.conditional_write_store
            }
        };
        match write_store.put_opts(&location, data.into(), options).await {
            Ok(result) => Ok(WriteResult::Success {
                version: VersionToken::from_parts(
                    result.e_tag,
                    result.version.filter(|_| !self.etag_version_tokens),
                )
                .encode(),
            }),
            Err(error)
                if is_write_precondition_failure(
                    &precondition,
                    &error,
                    self.conditional_request_conflicts,
                ) =>
            {
                // The caller sees only the loss; keep the provider's answer.
                tracing::debug!(path, %error, "conditional write was not applied");
                self.precondition_failed(path).await
            }
            Err(error) => Err(map_object_store_error(error)),
        }
    }

    async fn delete(&self, path: &str) -> Result<()> {
        match self.store.delete(&ObjectStorePath::from(path)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(map_object_store_error(error)),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.store
            .list(Some(&ObjectStorePath::from(prefix)))
            .try_collect::<Vec<_>>()
            .await
            .map(|metas| {
                metas
                    .into_iter()
                    .map(|meta| object_store_meta_to_meta(meta, self.etag_version_tokens))
                    .collect()
            })
            .map_err(map_object_store_error)
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        validate_page_cursor(prefix, start_after)?;
        if limit == 0 {
            return Ok(ListPage {
                objects: Vec::new(),
                next_start_after: None,
            });
        }
        if !self.ordered_listing {
            return Err(Error::storage(
                "bounded ordered listing is unsupported for this object-store adapter",
            ));
        }

        let prefix_path = ObjectStorePath::from(prefix);
        let stream = start_after.map_or_else(
            || self.store.list(Some(&prefix_path)),
            |start_after| {
                self.store
                    .list_with_offset(Some(&prefix_path), &ObjectStorePath::from(start_after))
            },
        );
        let objects = stream
            .take(limit)
            .try_collect::<Vec<_>>()
            .await
            .map_err(map_object_store_error)?
            .into_iter()
            .map(|meta| object_store_meta_to_meta(meta, self.etag_version_tokens))
            .collect::<Vec<_>>();
        validate_ordered_page(prefix, start_after, limit, &objects)?;
        let next_start_after = next_start_after(&objects, limit);
        Ok(ListPage {
            objects,
            next_start_after,
        })
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        match self.store.head(&ObjectStorePath::from(path)).await {
            Ok(meta) => Ok(Some(object_store_meta_to_meta(
                meta,
                self.etag_version_tokens,
            ))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(map_object_store_error(error)),
        }
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        let signer = self.signer.as_ref().ok_or_else(|| {
            Error::storage("signed URLs are not supported by this storage backend")
        })?;
        signer
            .signed_url(Method::GET, &ObjectStorePath::from(path), expiry)
            .await
            .map(|url| url.to_string())
            .map_err(map_object_store_error)
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::{
        VersionToken, is_object_generation, is_write_precondition_failure,
        object_store_meta_to_meta,
    };
    use arco_core::storage::WritePrecondition;

    fn s3_generic_error(message: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "S3",
            source: Box::new(io::Error::other(message.to_string())),
        }
    }

    /// How the vendored clients surface an HTTP 409 Conflict.
    fn conflict_error() -> object_store::Error {
        object_store::Error::AlreadyExists {
            path: "head.json".to_string(),
            source: Box::new(io::Error::other("409 ConditionalRequestConflict")),
        }
    }

    #[test]
    fn classifies_conflicts_as_losers_only_where_they_mean_a_lost_race() {
        let compare_and_swap = WritePrecondition::MatchesVersion("\"etag\"".to_string());
        for conflicts_lose in [true, false] {
            // Create-if-absent already treats an existing object as a loser.
            assert!(is_write_precondition_failure(
                &WritePrecondition::DoesNotExist,
                &conflict_error(),
                conflicts_lose
            ));
            // An unconditional write has no precondition to lose.
            assert!(!is_write_precondition_failure(
                &WritePrecondition::None,
                &conflict_error(),
                conflicts_lose
            ));
            // A rejected request that is not a conflict stays an error.
            assert!(!is_write_precondition_failure(
                &compare_and_swap,
                &s3_generic_error("Client error with status 400 Bad Request"),
                conflicts_lose
            ));
        }
        // A compare-and-swap write answered with 409 was not applied. Only a
        // store that sends 409 for a lost race reports it as a loser.
        assert!(is_write_precondition_failure(
            &compare_and_swap,
            &conflict_error(),
            true
        ));
        assert!(!is_write_precondition_failure(
            &compare_and_swap,
            &conflict_error(),
            false
        ));
    }

    #[test]
    fn object_generations_are_positive_canonical_64_bit_integers() {
        for generation in ["1", "42", "1700000000000042", "9223372036854775807"] {
            assert!(is_object_generation(generation), "{generation:?}");
        }
        for version in [
            "",
            "0",
            "00",
            "042",
            "-1",
            "+1",
            " 1",
            "1 ",
            "1.0",
            "1e3",
            "0x2a",
            "9223372036854775808",
            "18446744073709551616",
            "\u{0661}",
            "\"etag\"",
            "not-a-backend-version-token",
        ] {
            assert!(!is_object_generation(version), "{version:?}");
        }
    }

    #[test]
    fn version_metadata_preserves_default_and_legacy_tokens() {
        let meta = object_store::ObjectMeta {
            location: "head.json".into(),
            size: 2,
            last_modified: "2026-10-13T00:00:00Z".parse().unwrap(),
            e_tag: Some("\"etag\"".to_string()),
            version: Some("object-version".to_string()),
        };
        let default = object_store_meta_to_meta(meta.clone(), false);
        assert_eq!(
            default.version,
            r#"{"e_tag":"\"etag\"","version":"object-version"}"#
        );
        let etag = object_store_meta_to_meta(meta, true);
        assert_eq!(etag.version, r#"{"e_tag":"\"etag\"","version":null}"#);
        assert_eq!(
            super::exact_provider_version(&default.version).as_deref(),
            Some("object-version")
        );
        assert_eq!(super::exact_provider_version(&etag.version), None);
        assert_eq!(super::exact_provider_version(r#""etag""#), None);
        // Previously persisted R2 tokens still carry the ETag required for CAS.
        let legacy = VersionToken::decode(&default.version).to_update_version();
        assert_eq!(legacy.e_tag.as_deref(), Some("\"etag\""));
        assert_eq!(legacy.version.as_deref(), Some("object-version"));
        assert_eq!(
            VersionToken::decode("raw-generation").version.as_deref(),
            Some("raw-generation")
        );
    }

    #[test]
    fn classifies_s3_missing_etag_messages_as_precondition_failures() {
        let precondition = WritePrecondition::MatchesVersion("invalid".to_string());

        for message in [
            "ETag required for conditional update",
            "ETag required for conditional put",
            "MissingETag",
        ] {
            assert!(
                is_write_precondition_failure(&precondition, &s3_generic_error(message), true),
                "expected a precondition failure for: {message}"
            );
        }
    }
}
