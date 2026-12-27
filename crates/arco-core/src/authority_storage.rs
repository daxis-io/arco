//! Narrow storage capability for immutable authority objects and fenced heads.

use bytes::Bytes;
use std::ops::Range;

use crate::error::Result;
use crate::root_storage::RootStorage;
use crate::storage::{ObjectMeta, PutPreparation, StorageBackend, WritePrecondition, WriteResult};

/// Preconditions allowed for authority-object publication.
///
/// Authority storage deliberately excludes unconditional writes: immutable
/// objects are created once and mutable heads advance only through versioned
/// compare-and-swap.
#[derive(Debug, Clone)]
pub enum AuthorityWritePrecondition {
    /// Create an immutable object or initial authority head only when absent.
    DoesNotExist,
    /// Replace an authority head only when its opaque version token matches.
    MatchesVersion(String),
}

impl From<AuthorityWritePrecondition> for WritePrecondition {
    fn from(precondition: AuthorityWritePrecondition) -> Self {
        match precondition {
            AuthorityWritePrecondition::DoesNotExist => Self::DoesNotExist,
            AuthorityWritePrecondition::MatchesVersion(version) => Self::MatchesVersion(version),
        }
    }
}

/// Scope-preserving storage capability for authority artifacts and fenced heads.
///
/// The wrapper intentionally exposes no enumeration, deletion, signed URL, or
/// unconditional write operations. State kernels can therefore depend on the
/// minimum durable authority contract without acquiring provider or lifecycle
/// responsibilities.
#[derive(Clone)]
pub struct ScopedAuthorityStore {
    storage: RootStorage,
}

impl ScopedAuthorityStore {
    /// Narrows root-scoped storage to the authority capability.
    #[must_use]
    pub const fn new(storage: RootStorage) -> Self {
        Self { storage }
    }

    /// Returns the tenant ID enforced by the underlying scope.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        self.storage.tenant_id()
    }

    /// Returns the typed physical authority root.
    #[must_use]
    pub fn scope(&self) -> &crate::AuthorityScope {
        self.storage.scope()
    }

    /// Returns the legacy request workspace context for workspace and metastore
    /// roots, not the physical root ID.
    ///
    /// Unavailable for tenant identity roots to preserve their typed boundary.
    ///
    /// Use [`Self::scope`] for authority identity; state kernels must reject root
    /// families that their persisted scope representation cannot distinguish.
    #[must_use]
    pub fn workspace_id(&self) -> Option<&str> {
        Some(self.storage.as_legacy_scoped()?.workspace_id())
    }

    /// Whether a successful write proves the exact stored bytes.
    #[must_use]
    pub fn verifies_put_body(&self) -> bool {
        self.storage.verifies_put_body()
    }

    /// Reads an authority object at a scope-relative path.
    ///
    /// # Errors
    ///
    /// Returns path-validation, not-found, or backend errors.
    pub async fn get(&self, path: &str) -> Result<Bytes> {
        self.storage.get_raw(path).await
    }

    /// Reads a byte range from a scope-relative authority object.
    ///
    /// # Errors
    ///
    /// Returns path-validation, not-found, invalid-range, or backend errors.
    pub async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.storage.get_range(path, range).await
    }

    /// Reads bounded authority bytes and their matching opaque CAS metadata.
    ///
    /// # Errors
    /// Returns path-validation, not-found, size-bound, or storage errors.
    pub async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.storage.get_bounded_with_meta(path, max_bytes).await
    }

    /// Reads a scoped authority range with the backend's ownership statement.
    ///
    /// # Errors
    /// Returns path-validation, not-found, invalid-range, or backend errors.
    pub async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<crate::storage::ClassifiedBytes> {
        self.storage.get_range_with_ownership(path, range).await
    }

    /// Reads authority-object metadata without fetching its content.
    ///
    /// # Errors
    ///
    /// Returns path-validation or backend errors.
    pub async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.storage.head_raw(path).await
    }

    /// Publishes an immutable authority object or advances a fenced head.
    ///
    /// # Errors
    ///
    /// Returns path-validation or backend errors. Failed preconditions are
    /// represented by [`WriteResult::PreconditionFailed`].
    pub async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: AuthorityWritePrecondition,
    ) -> Result<WriteResult> {
        self.storage.put_raw(path, data, precondition.into()).await
    }

    /// Prepares one conditional authority write on this exact root.
    ///
    /// # Errors
    /// Path or admission errors here prove the write has not been sent.
    pub async fn prepare_put(
        &self,
        path: &str,
        data: Bytes,
        precondition: AuthorityWritePrecondition,
    ) -> Result<PutPreparation<'_>> {
        self.storage
            .prepare_put(path, data, precondition.into())
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::{AuthorityWritePrecondition, ScopedAuthorityStore};
    use crate::storage::{MemoryBackend, WriteResult};
    use crate::{RootStorage, ScopedStorage};

    #[tokio::test]
    async fn prepared_writes_defer_io_and_keep_the_original_condition() -> crate::Result<()> {
        let backend = Arc::new(MemoryBackend::new());
        let root = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        let other = ScopedStorage::new(backend, "another", "workspace")?;
        let store = ScopedAuthorityStore::new(root.into());
        let path = "indexed/head";
        let create = AuthorityWritePrecondition::DoesNotExist;
        assert!(
            store
                .prepare_put("../other", "bad".into(), create.clone())
                .await
                .is_err()
        );

        let dropped = store
            .prepare_put(path, "unused".into(), create.clone())
            .await?;
        drop(dropped);
        assert!(store.head(path).await?.is_none());
        let initial = store.prepare_put(path, "initial".into(), create).await?;
        assert!(store.head(path).await?.is_none());
        let WriteResult::Success { version } = initial.submit().await? else {
            panic!("initial HEAD should be absent");
        };
        let condition = AuthorityWritePrecondition::MatchesVersion(version);
        let delayed = store
            .prepare_put(path, "late".into(), condition.clone())
            .await?;
        assert!(matches!(
            store.put(path, "winner".into(), condition).await?,
            WriteResult::Success { .. }
        ));
        assert!(matches!(
            delayed.submit().await?,
            WriteResult::PreconditionFailed { .. }
        ));
        assert_eq!(store.get(path).await?, Bytes::from_static(b"winner"));
        assert!(other.head_raw(path).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn classified_memory_ranges_preserve_shared_origin_and_scope() -> crate::Result<()> {
        use crate::storage::{BytesBackingOwnership, StorageBackend};
        let backend = Arc::new(MemoryBackend::new());
        let scoped = ScopedStorage::new(backend.clone(), "tenant", "workspace")?;
        let authority = ScopedAuthorityStore::new(scoped.clone().into());
        let mut data = Vec::with_capacity(4096);
        data.extend_from_slice(b"abcdef");
        assert!(data.capacity() > data.len());
        authority
            .put(
                "payload",
                data.into(),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await?;
        let full = authority.get_range_with_ownership("payload", 0..99).await?;
        let part = authority.get_range_with_ownership("payload", 1..4).await?;
        assert_eq!(full.bytes.as_ref(), b"abcdef");
        assert_eq!(part.bytes.as_ref(), b"bcd");
        assert_eq!(
            full.ownership,
            BytesBackingOwnership::BackendOriginShared { held_len: 6 }
        );
        assert_eq!(
            part.ownership,
            BytesBackingOwnership::BackendOriginShared { held_len: 3 }
        );
        let through_trait =
            StorageBackend::get_range_with_ownership(&scoped, "payload", 2..3).await?;
        assert_eq!(
            through_trait.ownership,
            BytesBackingOwnership::BackendOriginShared { held_len: 1 }
        );
        assert!(
            authority
                .get_range_with_ownership("../payload", 0..1)
                .await
                .is_err()
        );
        scoped.delete("payload").await?;
        assert_eq!(
            part.bytes.as_ref(),
            b"bcd",
            "deletion does not release a held handle"
        );
        Ok(())
    }

    #[tokio::test]
    async fn exposes_only_scoped_reads_heads_and_conditional_writes() {
        let scoped =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let authority = ScopedAuthorityStore::new(RootStorage::Scoped(scoped));

        assert_eq!(authority.tenant_id(), "tenant");
        assert_eq!(authority.workspace_id(), Some("workspace"));
        assert_eq!(authority.scope().workspace_id(), Some("workspace"));
        let created = authority
            .put(
                "control/v1/domains/catalog/current.json",
                Bytes::from_static(b"v1"),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let WriteResult::Success { version } = created else {
            panic!("create must succeed");
        };
        assert_eq!(
            authority
                .get("control/v1/domains/catalog/current.json")
                .await
                .unwrap(),
            Bytes::from_static(b"v1")
        );
        assert_eq!(
            authority
                .head("control/v1/domains/catalog/current.json")
                .await
                .unwrap()
                .unwrap()
                .version,
            version
        );

        let replaced = authority
            .put(
                "control/v1/domains/catalog/current.json",
                Bytes::from_static(b"v2"),
                AuthorityWritePrecondition::MatchesVersion(version),
            )
            .await
            .unwrap();
        assert!(matches!(replaced, WriteResult::Success { .. }));
    }

    #[tokio::test]
    async fn retains_scoped_path_validation() {
        let scoped =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let authority = ScopedAuthorityStore::new(RootStorage::Scoped(scoped));

        assert!(authority.get("../other/head.json").await.is_err());
        assert!(
            authority
                .get_range("../other/head.json", 0..1)
                .await
                .is_err()
        );
        assert!(
            authority
                .put(
                    "/absolute/head.json",
                    Bytes::new(),
                    AuthorityWritePrecondition::DoesNotExist,
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn ranges_preserve_scope_and_exact_bytes() {
        let backend = Arc::new(MemoryBackend::new());
        let authority = ScopedAuthorityStore::new(RootStorage::Scoped(
            ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap(),
        ));
        let other = ScopedAuthorityStore::new(RootStorage::Scoped(
            ScopedStorage::new(backend, "tenant", "other").unwrap(),
        ));
        authority
            .put(
                "segment",
                Bytes::from_static(b"abcdef"),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert_eq!(
            authority.get_range("segment", 2..5).await.unwrap(),
            Bytes::from_static(b"cde")
        );
        assert_eq!(
            authority.get_range("segment", 0..7).await.unwrap(),
            Bytes::from_static(b"abcdef")
        );
        assert!(other.get_range("segment", 0..1).await.is_err());
    }

    #[test]
    fn workspace_id_is_none_for_identity_authority_store() {
        let authority = ScopedAuthorityStore::new(RootStorage::Identity(
            crate::IdentityStorage::new(Arc::new(MemoryBackend::new()), "acme").unwrap(),
        ));
        assert_eq!(authority.tenant_id(), "acme");
        assert!(authority.workspace_id().is_none());
        assert!(matches!(
            authority.scope().root(),
            crate::AuthorityRoot::TenantIdentity
        ));
    }

    #[test]
    fn workspace_id_is_some_for_scoped_authority_store() {
        let authority = ScopedAuthorityStore::new(RootStorage::Scoped(
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "prod").unwrap(),
        ));
        assert_eq!(authority.workspace_id(), Some("prod"));
    }
}
