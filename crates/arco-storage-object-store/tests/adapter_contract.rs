//! Contract tests for provider-neutral object-store protocol translation.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use std::fmt;
use std::io;
use std::sync::{Arc, Mutex};

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_storage_object_store::{ObjectStoreBackend, no_automatic_request_retries};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{FutureExt as _, stream::BoxStream};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectStorePath;
use object_store::{
    CopyOptions, DynObjectStore, GetOptions, GetResult, ListResult, MultipartUpload, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion,
};

#[derive(Debug, Default)]
struct TestStore {
    inner: InMemory,
    reject_writes: bool,
    /// Answers every compare-and-swap write as the vendored clients surface
    /// an HTTP 409 Conflict, without applying it.
    conflict_updates: bool,
    writes: Mutex<Vec<PutMode>>,
    reads: Mutex<Vec<GetOptions>>,
    extra_range_body: Option<Bytes>,
    extra_full_body: Option<Bytes>,
    range_size_override: Option<u64>,
    range_version_override: Option<String>,
    range_override: Option<std::ops::Range<u64>>,
    range_etag_override: Option<String>,
    full_size_override: Option<u64>,
    omit_etag: bool,
}

impl fmt::Display for TestStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("test-store")
    }
}

#[async_trait]
impl ObjectStore for TestStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.writes.lock().unwrap().push(options.mode.clone());
        if self.reject_writes {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: Box::new(io::Error::new(io::ErrorKind::NotFound, "missing root")),
            });
        }
        if self.conflict_updates && matches!(options.mode, PutMode::Update(_)) {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: Box::new(io::Error::other("409 ConditionalRequestConflict")),
            });
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.reads.lock().unwrap().push(options.clone());
        let requested = options.range.clone();
        let range = requested.is_some();
        let mut result = self.inner.get_opts(location, options).await?;
        if let Some(extra) = if range {
            &self.extra_range_body
        } else {
            &self.extra_full_body
        } {
            let bytes = result.bytes().await?;
            result = self.inner.get_opts(location, GetOptions::default()).await?;
            result.range = 0..bytes.len() as u64;
            result.payload =
                object_store::GetResultPayload::Stream(Box::pin(futures::stream::iter([
                    Ok(bytes),
                    Ok(extra.clone()),
                ])));
        }
        if let Some(size) = self.range_size_override
            && let Some(object_store::GetRange::Bounded(range)) = requested
        {
            result.meta.size = size;
            result.range = range.start..range.end.min(size);
        }
        if !range && let Some(size) = self.full_size_override {
            result.meta.size = size;
            result.range = 0..size;
        }
        if range {
            if let Some(range) = &self.range_override {
                result.range = range.clone();
            }
            if let Some(version) = &self.range_version_override {
                result.meta.version = Some(version.clone());
            }
            if let Some(etag) = &self.range_etag_override {
                result.meta.e_tag = Some(etag.clone());
            }
        }
        if self.omit_etag {
            result.meta.e_tag = None;
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectStorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn ordered_memory_adapter() -> ObjectStoreBackend {
    let store: Arc<DynObjectStore> = Arc::new(InMemory::new());
    ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
        store.clone(),
        store,
        None,
    )
}

#[test]
fn provider_request_policy_does_not_retry_ambiguous_writes() {
    assert_eq!(no_automatic_request_retries().max_retries, 0);
}

#[tokio::test]
async fn translates_create_compare_and_swap_range_and_delete() {
    let backend = ordered_memory_adapter();
    let first = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"version-one"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("create");
    let WriteResult::Success { version: first } = first else {
        panic!("initial create must succeed");
    };

    let duplicate = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"duplicate"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("duplicate is a typed result");
    assert!(matches!(
        duplicate,
        WriteResult::PreconditionFailed { current_version } if current_version == first
    ));
    assert_eq!(
        backend
            .get_range("authority/head.json", 8..64)
            .await
            .unwrap(),
        Bytes::from_static(b"one")
    );

    let update = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"version-two"),
            WritePrecondition::MatchesVersion(first.clone()),
        )
        .await
        .expect("matching update");
    let WriteResult::Success { version: second } = update else {
        panic!("matching update must succeed");
    };
    assert_ne!(first, second);

    let stale = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"stale"),
            WritePrecondition::MatchesVersion(first),
        )
        .await
        .expect("stale update is a typed result");
    assert!(matches!(
        stale,
        WriteResult::PreconditionFailed { current_version } if current_version == second
    ));

    backend.delete("authority/head.json").await.unwrap();
    backend.delete("authority/head.json").await.unwrap();
    assert!(backend.head("authority/head.json").await.unwrap().is_none());

    let recreated = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"version-three"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("recreate");
    let WriteResult::Success { version: recreated } = recreated else {
        panic!("recreate must succeed");
    };
    assert_ne!(second, recreated);

    let pre_delete_token = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"stale-after-recreate"),
            WritePrecondition::MatchesVersion(second),
        )
        .await
        .expect("stale post-recreate update is a typed result");
    assert!(matches!(
        pre_delete_token,
        WriteResult::PreconditionFailed { current_version } if current_version == recreated
    ));
}

#[tokio::test]
async fn ordered_paging_is_exclusive_and_defers_insertions_before_the_cursor() {
    let backend = ordered_memory_adapter();
    for path in ["ledger/a.json", "ledger/c.json"] {
        backend
            .put(path, Bytes::from_static(b"event"), WritePrecondition::None)
            .await
            .unwrap();
    }
    let first = backend.list_page("ledger/", None, 2).await.unwrap();
    assert_eq!(first.next_start_after.as_deref(), Some("ledger/c.json"));

    for path in ["ledger/b.json", "ledger/d.json"] {
        backend
            .put(path, Bytes::from_static(b"event"), WritePrecondition::None)
            .await
            .unwrap();
    }
    let second = backend
        .list_page("ledger/", first.next_start_after.as_deref(), 2)
        .await
        .unwrap();
    assert_eq!(
        second
            .objects
            .iter()
            .map(|object| object.path.as_str())
            .collect::<Vec<_>>(),
        ["ledger/d.json"]
    );
    assert!(second.next_start_after.is_none());
}

#[tokio::test]
async fn generic_adapter_fails_closed_for_bounded_listing() {
    let store: Arc<DynObjectStore> = Arc::new(InMemory::new());
    let backend = ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None);
    let empty = backend.list_page("ledger/", None, 0).await.unwrap();
    assert!(empty.objects.is_empty());
    assert!(empty.next_start_after.is_none());
    let error = backend.list_page("ledger/", None, 1).await.unwrap_err();
    assert!(error.to_string().contains("unsupported"));
}

#[tokio::test]
async fn non_cas_not_found_writes_remain_operational_errors() {
    let store: Arc<DynObjectStore> = Arc::new(TestStore {
        reject_writes: true,
        ..Default::default()
    });
    let backend = ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None);
    for precondition in [WritePrecondition::DoesNotExist, WritePrecondition::None] {
        let write = backend
            .put(
                "missing-root/head.json",
                Bytes::from_static(b"v1"),
                precondition,
            )
            .await;
        assert!(
            write.is_err(),
            "NotFound must not become a CAS loser: {write:?}"
        );
    }
}

#[tokio::test]
async fn conflicting_compare_and_swap_is_a_typed_loser_with_the_current_version() {
    let store = Arc::new(TestStore {
        conflict_updates: true,
        ..Default::default()
    });
    let backend = ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None)
        .with_conditional_request_conflicts();
    let WriteResult::Success { version } = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"v1"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap()
    else {
        panic!("seed write must succeed");
    };

    // The provider refused every racer, so the loser reads back the version
    // it holds and can retry.
    let refused = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"v2"),
            WritePrecondition::MatchesVersion(version.clone()),
        )
        .await
        .expect("a 409 on a compare-and-swap write is a typed result");
    assert!(
        matches!(
            &refused,
            WriteResult::PreconditionFailed { current_version } if *current_version == version
        ),
        "{refused:?}"
    );

    // A delete that won the race leaves no version to read back.
    let deleted = backend
        .put(
            "authority/deleted.json",
            Bytes::from_static(b"v2"),
            WritePrecondition::MatchesVersion(version),
        )
        .await
        .expect("a 409 on a compare-and-swap write is a typed result");
    assert!(
        matches!(
            &deleted,
            WriteResult::PreconditionFailed { current_version } if current_version.is_empty()
        ),
        "{deleted:?}"
    );
}

#[tokio::test]
async fn conflicting_compare_and_swap_stays_an_error_without_the_opt_in() {
    let store = Arc::new(TestStore {
        conflict_updates: true,
        ..Default::default()
    });
    let backend =
        ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store.clone(), None);
    let WriteResult::Success { version } = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"v1"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap()
    else {
        panic!("seed write must succeed");
    };
    store.reads.lock().unwrap().clear();

    // Outside S3, a 409 on a compare-and-swap write is not a lost race: Azure
    // sends it when the blob refuses writes. It stays a storage error.
    let write = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"v2"),
            WritePrecondition::MatchesVersion(version.clone()),
        )
        .await;
    assert!(write.is_err(), "{write:?}");
    let reads = store.reads.lock().unwrap().len();
    assert_eq!(reads, 0, "nothing is read back after a storage error");

    // Create-if-absent still reports an existing object as a loser.
    let duplicate = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"duplicate"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            &duplicate,
            WriteResult::PreconditionFailed { current_version } if *current_version == version
        ),
        "{duplicate:?}"
    );
}

/// Sends one compare-and-swap write and returns its result with the write
/// modes that reached the store.
async fn compare_and_swap(
    backend: &ObjectStoreBackend,
    store: &TestStore,
    token: &str,
) -> (WriteResult, Vec<PutMode>) {
    let result = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"candidate"),
            WritePrecondition::MatchesVersion(token.to_string()),
        )
        .await
        .expect("compare-and-swap is a typed result");
    (result, std::mem::take(&mut *store.writes.lock().unwrap()))
}

#[tokio::test]
async fn generation_preconditions_send_only_tokens_with_a_generation() {
    let store = Arc::new(TestStore::default());
    let backend =
        ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store.clone(), None);
    let generations = backend.clone().with_generation_preconditions();
    let WriteResult::Success { version: current } = backend
        .put(
            "authority/head.json",
            Bytes::from_static(b"v1"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap()
    else {
        panic!("seed write must succeed");
    };
    store.writes.lock().unwrap().clear();
    let lost_to_current = |result: &WriteResult| match result {
        WriteResult::PreconditionFailed { current_version } => *current_version == current,
        WriteResult::Success { .. } => false,
    };

    // The in-memory store issues ETag-only tokens, which carry no generation.
    for token in [
        "not-a-backend-version-token",
        "",
        "0",
        "-42",
        "042",
        current.as_str(),
    ] {
        let (result, sent) = compare_and_swap(&generations, &store, token).await;
        assert!(lost_to_current(&result), "{token:?}: {result:?}");
        assert!(sent.is_empty(), "{token:?} must not be sent: {sent:?}");
    }

    // A generation is sent; this store then refuses it for lacking an ETag.
    let (result, sent) = compare_and_swap(&generations, &store, "42").await;
    assert!(lost_to_current(&result), "{result:?}");
    assert_eq!(
        sent,
        [PutMode::Update(UpdateVersion {
            e_tag: None,
            version: Some("42".to_string()),
        })]
    );

    // Without generation preconditions every token stays opaque and is sent.
    let (result, sent) = compare_and_swap(&backend, &store, "not-a-backend-version-token").await;
    assert!(lost_to_current(&result), "{result:?}");
    assert_eq!(sent.len(), 1, "{sent:?}");
}

#[tokio::test]
async fn conditional_range_uses_if_match_and_rejects_changed_provider_evidence() {
    for (store, valid) in [
        (TestStore::default(), true),
        (
            TestStore {
                range_override: Some(1..3),
                ..TestStore::default()
            },
            false,
        ),
        (
            TestStore {
                range_version_override: Some("new-version".into()),
                ..TestStore::default()
            },
            false,
        ),
        (
            TestStore {
                range_etag_override: Some("different-etag".into()),
                ..TestStore::default()
            },
            false,
        ),
        (
            TestStore {
                range_size_override: Some(3),
                ..TestStore::default()
            },
            false,
        ),
        (
            TestStore {
                extra_range_body: Some(Bytes::from_static(b"extra")),
                ..TestStore::default()
            },
            false,
        ),
    ] {
        let store = Arc::new(store);
        // Even with ETag-only CAS tokens the read must check the provider version.
        let backend = ObjectStoreBackend::new_with_conditional_write_store(
            store.clone(),
            store.clone(),
            None,
        )
        .with_etag_version_tokens();
        backend
            .put(
                "object",
                Bytes::from_static(b"abcdef"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let (_, identity) = backend
            .get_bounded_for_conditional_range("object", 6)
            .await
            .unwrap();
        let result = backend.get_range_if_match("object", 0..2, &identity).await;
        if valid {
            assert_eq!(result.unwrap(), Bytes::from_static(b"ab"));
        } else {
            assert!(result.is_err());
        }

        let reads = store.reads.lock().unwrap();
        assert_eq!(reads.len(), 2);
        assert_eq!(reads[1].range, Some(object_store::GetRange::Bounded(0..2)));
        assert_eq!(reads[1].if_match, identity.etag);
        assert!(reads[1].version.is_none());
        drop(reads);
    }
}

#[tokio::test]
async fn bounded_ranges_use_one_native_get_without_preliminary_head() {
    let store = Arc::new(TestStore::default());
    store
        .inner
        .put(
            &ObjectStorePath::from("range"),
            Bytes::from_static(b"abcd").into(),
        )
        .await
        .unwrap();
    let backend =
        ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store.clone(), None);
    assert_eq!(
        backend.get_range("range", 1..100).await.unwrap(),
        Bytes::from_static(b"bcd")
    );
    let reads = store.reads.lock().unwrap();
    assert_eq!(reads.len(), 1, "a bounded probe must be one native GET");
    assert!(!reads[0].head);
    assert_eq!(
        reads[0].range,
        Some(object_store::GetRange::Bounded(1..100))
    );
    drop(reads);
}

#[tokio::test]
async fn bounded_ranges_reject_oversized_response_body() {
    let store = Arc::new(TestStore {
        extra_range_body: Some(Bytes::from_static(b"overflow")),
        ..Default::default()
    });
    store
        .inner
        .put(
            &ObjectStorePath::from("range"),
            Bytes::from_static(b"abcd").into(),
        )
        .await
        .unwrap();
    let backend = ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None);
    assert!(
        backend.get_range("range", 0..2).await.is_err(),
        "oversized range body must be rejected"
    );
}

#[tokio::test]
async fn bounded_ranges_preserve_arco_eof_and_invalid_input_contract() {
    let backend = ordered_memory_adapter();
    backend
        .put(
            "range",
            Bytes::from_static(b"abcd"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    backend
        .put("empty", Bytes::new(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    for range in [0..0, 2..2, 4..4, 4..100] {
        assert_eq!(
            backend.get_range("range", range).await.unwrap(),
            Bytes::new()
        );
    }
    assert_eq!(
        backend.get_range("empty", 0..1).await.unwrap(),
        Bytes::new()
    );
    for range in [5..6, std::ops::Range { start: 3, end: 2 }] {
        assert!(matches!(
            backend.get_range("range", range).await,
            Err(arco_core::Error::InvalidInput(_))
        ));
    }
    assert!(matches!(
        backend.get_range("missing", 0..1).await,
        Err(arco_core::Error::NotFound(_))
    ));
}

#[tokio::test]
async fn bounded_ranges_do_not_allocate_from_untrusted_reported_size() {
    for reported in [Some(u64::MAX), None] {
        let store = Arc::new(TestStore {
            range_size_override: reported,
            ..Default::default()
        });
        store
            .inner
            .put(
                &ObjectStorePath::from("range"),
                Bytes::from_static(b"abcd").into(),
            )
            .await
            .unwrap();
        let backend =
            ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None);
        let outcome = std::panic::AssertUnwindSafe(backend.get_range("range", 0..u64::MAX))
            .catch_unwind()
            .await;
        assert!(
            outcome.is_ok(),
            "provider metadata must not select an enormous allocation"
        );
        let result = outcome.unwrap();
        if reported.is_some() {
            assert!(result.is_err(), "short body must be rejected");
        } else {
            assert_eq!(result.unwrap(), Bytes::from_static(b"abcd"));
        }
    }
}

#[tokio::test]
async fn bounded_read_returns_the_gets_bytes_and_cas_version_without_heads() {
    let store = Arc::new(TestStore::default());
    let backend =
        ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store.clone(), None);
    backend
        .put(
            "head",
            Bytes::from_static(b"first"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let (bytes, meta) = backend.get_bounded_with_meta("head", 5).await.unwrap();
    assert_eq!(bytes, Bytes::from_static(b"first"));
    assert_eq!(meta.size, 5);
    assert_eq!(meta.path, "head");
    let reads = store.reads.lock().unwrap().clone();
    assert_eq!(reads.len(), 1, "a bounded versioned read is one GET");
    assert!(!reads[0].head);
    backend
        .put(
            "head",
            Bytes::from_static(b"other"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        backend
            .put(
                "head",
                Bytes::from_static(b"stale"),
                WritePrecondition::MatchesVersion(meta.version)
            )
            .await
            .unwrap(),
        WriteResult::PreconditionFailed { .. }
    ));
    assert_eq!(bytes, Bytes::from_static(b"first"));
}

#[tokio::test]
async fn bounded_read_rejects_oversize_and_preserves_empty_and_missing_objects() {
    let backend = ordered_memory_adapter();
    backend
        .put(
            "head",
            Bytes::from_static(b"first"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(backend.get_bounded_with_meta("head", 4).await.is_err());
    assert!(backend.get_bounded_with_meta("head", 0).await.is_err());
    backend
        .put("empty", Bytes::new(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let (bytes, meta) = backend.get_bounded_with_meta("empty", 0).await.unwrap();
    assert!(bytes.is_empty());
    assert_eq!(meta.size, 0);
    assert!(matches!(
        backend.get_bounded_with_meta("missing", 5).await,
        Err(arco_core::Error::NotFound(_))
    ));
}

#[tokio::test]
async fn bounded_read_rejects_a_body_longer_than_its_metadata() {
    let store = Arc::new(TestStore {
        extra_full_body: Some(Bytes::from_static(b"overflow")),
        ..Default::default()
    });
    store
        .inner
        .put(
            &ObjectStorePath::from("head"),
            Bytes::from_static(b"body").into(),
        )
        .await
        .unwrap();
    let backend = ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None);
    assert!(backend.get_bounded_with_meta("head", 32).await.is_err());
}

#[tokio::test]
async fn bounded_read_rejects_short_body_oversize_metadata_and_missing_etag() {
    for (full_size_override, omit_etag) in [(Some(8), false), (Some(u64::MAX), false), (None, true)]
    {
        let store = Arc::new(TestStore {
            full_size_override,
            omit_etag,
            ..Default::default()
        });
        store
            .inner
            .put(
                &ObjectStorePath::from("head"),
                Bytes::from_static(b"body").into(),
            )
            .await
            .unwrap();
        let backend =
            ObjectStoreBackend::new_with_conditional_write_store(store.clone(), store, None);
        assert!(backend.get_bounded_with_meta("head", 16).await.is_err());
    }
}

#[tokio::test]
async fn scoped_bounded_read_preserves_path_isolation_and_native_get() {
    let store = Arc::new(TestStore::default());
    let backend = Arc::new(ObjectStoreBackend::new_with_conditional_write_store(
        store.clone(),
        store.clone(),
        None,
    ));
    let scope = arco_core::ScopedStorage::new(backend, "tenant", "workspace").unwrap();
    scope
        .put_raw(
            "head",
            Bytes::from_static(b"body"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let (bytes, meta) = scope.get_bounded_with_meta("head", 4).await.unwrap();
    assert_eq!(bytes, Bytes::from_static(b"body"));
    assert_eq!(meta.path, "tenant=tenant/workspace=workspace/head");
    assert_eq!(store.reads.lock().unwrap().len(), 1);
    let root = arco_core::RootStorage::from(scope.clone());
    assert_eq!(
        root.get_bounded_with_meta("head", 4).await.unwrap().0,
        bytes
    );
    let authority = arco_core::ScopedAuthorityStore::new(root);
    assert_eq!(
        authority.get_bounded_with_meta("head", 4).await.unwrap().0,
        bytes
    );
    assert_eq!(store.reads.lock().unwrap().len(), 3);
    assert!(
        scope
            .get_bounded_with_meta("../other/head", 4)
            .await
            .is_err()
    );
    assert_eq!(store.reads.lock().unwrap().len(), 3);
}
