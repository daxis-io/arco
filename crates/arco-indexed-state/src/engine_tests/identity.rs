//! Tenant identity uses the same allocation, conditional publication and witness
//! as catalog roots, but only the records tree is writable.
use super::*;
use arco_core::IdentityStorage;

fn identity(backend: &Arc<Backend>, tenant: &str) -> Authority {
    let storage = IdentityStorage::new(backend.clone(), tenant).unwrap();
    Authority::new(storage, FIXTURE_ALLOCATION)
}

#[tokio::test]
async fn identity_binds_backend_tenant_and_allocation() {
    let backend = Arc::new(Backend::default());
    let storage = RootStorage::from(IdentityStorage::new(backend.clone(), "tenant").unwrap());
    let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
    let workspace = backend.storage("identity");
    let other = identity(&backend, "other");
    let separate = identity(&Arc::default(), "tenant");
    assert!(authority.matches_root(&storage));
    assert!(!authority.matches_storage(&workspace));
    assert!(!other.matches_root(&storage));
    assert!(!separate.matches_root(&storage));

    authority.initialize_empty().await.unwrap();
    other.initialize_empty().await.unwrap();
    let catalog = Authority::new(workspace, FIXTURE_ALLOCATION);
    catalog.initialize_empty().await.unwrap();
    let token = put(&authority, "principal/a", "active").await;
    let bytes = storage.get_raw(HEAD).await.unwrap();
    for wrong in [other, catalog] {
        assert!(wrong.decode_capture(&bytes).is_err());
        assert!(wrong.get_at(&token, "principal/a").await.is_err());
    }
    let wrong = Authority::new(storage, OTHER_ALLOCATIONS[0]);
    assert!(matches!(
        wrong.capture_current().await,
        Err(Error::OtherAllocation)
    ));
    assert!(matches!(
        wrong.check_proposed_head(&bytes),
        Err(Error::OtherAllocation)
    ));
}

#[test]
fn subject_digest_has_its_own_domain_and_scope() {
    let backend = Arc::new(Backend::default());
    let authority = identity(&backend, "tenant");
    let framed = b"\0\0\0\x06issuer\0\0\0\x03sub\0\0\0\x05alice";
    let digest = authority.record_digest(RecordDigest::Subject, framed);
    assert_eq!(
        digest,
        "306e5041b9f81e025ce55a32f2256ea216db2b9c71c0d4c805e1eb85fec4bfa5"
    );
    assert_ne!(
        digest,
        authority.record_digest(RecordDigest::Principal, framed)
    );
    assert_ne!(
        digest,
        identity(&backend, "other").record_digest(RecordDigest::Subject, framed)
    );
}

#[tokio::test]
async fn one_command_per_identity_revision_and_no_catalog_operations() {
    let backend = Arc::new(Backend::default());
    let authority = identity(&backend, "tenant");
    assert!(matches!(
        authority.initialize_rows_fixture(BTreeMap::new()).await,
        Err(Error::Unsupported(_))
    ));
    let empty = authority.initialize_empty().await.unwrap();
    backend.counts.reset();
    assert!(matches!(
        authority.begin_restore(&empty).await,
        Err(Error::Unsupported(_))
    ));
    assert_eq!(backend.counts.snapshot(), [0; 7]);
    let mut txn = authority.begin_points().await.unwrap();
    assert!(matches!(
        txn.put("kv/a", vec![1]).await,
        Err(Error::Unsupported(_))
    ));
    assert!(txn.publish().await.is_err());
    assert!(matches!(
        publish_position(&authority, position(1, "grant")).await,
        Err(Error::Unsupported(_))
    ));
    let checkpoint = permission_checkpoints::checkpoint(1, "grant");
    let (result, work) = authority
        .begin_points()
        .await
        .unwrap()
        .publish_checkpointed_permissions(checkpoint.position.clone(), checkpoint)
        .await;
    assert!(matches!(result, Err(Error::Unsupported(_))));
    assert_eq!(work.put_attempts, 0);
    assert_eq!(backend.counts.snapshot()[4], 0);
    assert_eq!(authority.capture_current().await.unwrap().token(), &empty);

    let mut txn = authority.begin_points().await.unwrap();
    txn.put("principal/a", b"active".to_vec()).await.unwrap();
    txn.put("administrators", b"a".to_vec()).await.unwrap();
    assert!(matches!(txn.next_command(), Err(Error::NextRevision)));
    assert_eq!(txn.command(), 0);
    let (first, _) = txn.publish().await.unwrap();
    assert_eq!(first.revision(), 1);
    assert_eq!(first.root.catalog, empty.root.catalog);
    assert_eq!(first.root.records.count, 2);
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    assert_eq!(authority.capture_current().await.unwrap().token(), &first);
    let second = put(&authority, "principal/a", "disabled").await;
    assert_eq!(second.revision(), 2);
    assert_eq!(
        read(&authority, &first, "principal/a").await,
        Some(b"active".to_vec())
    );
    assert_eq!(read(&authority, &empty, "principal/a").await, None);
}

#[tokio::test]
async fn a_lost_identity_reply_fences_the_competitor_and_resolves_after_packing() {
    let backend = Arc::new(Backend::default());
    let authority = identity(&backend, "tenant");
    authority.initialize_empty().await.unwrap();
    let mut first = authority.begin_points().await.unwrap();
    let mut stale = authority.cold().begin_points().await.unwrap();
    assert!(first.same_base(&stale));
    first
        .put("principal/a", b"disabled".to_vec())
        .await
        .unwrap();
    stale.put("principal/a", b"active".to_vec()).await.unwrap();
    let published = first.attempt();
    let rejected = stale.attempt();
    backend.lose(HEAD_NEEDLE, true);
    assert!(matches!(first.publish().await, Err(Error::Ambiguous)));
    assert!(matches!(stale.publish().await, Err(Error::Conflict)));
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();

    let reader = authority.cold();
    let mut pin = reader.begin_points().await.unwrap();
    assert_eq!(pin.base_token().revision(), 1);
    assert_eq!(
        pin.resolve(&published).await.unwrap(),
        Resolution::Published(Box::new(pin.base_token().clone()))
    );
    assert_eq!(
        pin.resolve(&rejected).await.unwrap(),
        Resolution::NotPublished
    );
    assert_eq!(
        pin.get("principal/a").await.unwrap(),
        Some((b"disabled".to_vec(), Some(1)))
    );
    assert_eq!(pin.work().put_attempts, 0);
}

#[tokio::test]
async fn identity_refuses_trimmed_restored_or_catalog_heads() {
    let authority = identity(&Arc::default(), "tenant");
    authority.initialize_empty().await.unwrap();
    put(&authority, "principal/a", "active").await;
    let capture = authority.capture_current().await.unwrap();
    let valid = authority
        .open_head(&Bytes::copy_from_slice(capture.encoded()))
        .unwrap();
    let mut trimmed = valid.clone();
    trimmed.metadata.history.oldest = 1;
    let mut restored = valid.clone();
    restored.metadata.restore_generation = 1;
    let mut positioned = valid.clone();
    positioned.metadata.permissions = Some(position(1, "grant"));
    let mut checkpointed = positioned.clone();
    checkpointed.metadata.permission_checkpoint =
        Some(permission_checkpoints::checkpoint(1, "grant"));
    let mut catalog = valid;
    catalog.metadata.current.catalog = catalog.metadata.current.records.clone();
    *catalog.metadata.recent.last_mut().unwrap() = catalog.metadata.current.clone();
    for bad in [trimmed, restored, positioned, checkpointed, catalog] {
        let bytes = bad.encode().unwrap();
        // Structurally valid v1 data, inadmissible at an identity root.
        Head::decode(authority.scope(), &bytes).unwrap();
        assert!(matches!(
            authority.check_proposed_head(&bytes),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            authority.decode_capture(&bytes),
            Err(Error::Invalid(_))
        ));
        authority
            .context
            .storage
            .put_raw(HEAD, bytes, WritePrecondition::None)
            .await
            .unwrap();
        assert!(matches!(
            authority.cold().begin_points().await,
            Err(Error::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn a_pack_cannot_trim_identity_history_behind_a_complete_head() {
    let writer = identity(&Arc::default(), "tenant");
    writer.initialize_empty().await.unwrap();
    put(&writer, "principal/a", "active").await;
    let mut head = writer.pin().await.unwrap().head;
    // Keep all pages, and the root being read, but drop the genesis root.
    let (pack, _, bytes) = format::encode_pack(
        writer.scope(),
        &new_id(),
        head.metadata.write.sequence,
        (0, 1),
        vec![head.metadata.current.clone()],
        head.pages(),
    )
    .unwrap();
    writer
        .upload(
            &format::pack_path(&pack.object),
            &bytes,
            &mut Work::default(),
        )
        .await
        .unwrap();
    head.metadata.packs.push(pack);
    head.metadata.recent.clear();
    head.set_pages(Pages::new());
    let encoded = head.encode().unwrap();
    for need in [Need::Pages, Need::Root] {
        let reader = writer.cold();
        let mut session = reader.head_session(&encoded, String::new()).unwrap();
        assert!(matches!(
            reader.root_at(1, need, &mut session).await,
            Err(Error::Invalid("trimmed tenant identity pack"))
        ));
    }
}

#[tokio::test]
async fn warm_identity_reads_recheck_head_but_physical_checks_still_read_packs() {
    let backend = Arc::new(Backend::default());
    let writer = identity(&backend, "tenant");
    writer.initialize_empty().await.unwrap();
    put(&writer, "principal/a", "active").await;
    writer.pack().await.unwrap();
    let reader = writer.cold();
    backend.counts.reset();
    let packed = reader
        .verified_identity_head_with_root_location(MAX_HEAD)
        .await
        .unwrap();
    assert!(!packed.root_inline);
    assert!(backend.counts.snapshot()[1] > 0);
    backend.fail_range.store(true, Ordering::SeqCst);
    backend.counts.reset();
    let warmed = reader
        .verified_identity_head_with_root_location(MAX_HEAD)
        .await
        .unwrap();
    assert_eq!(warmed.bytes, packed.bytes);
    assert_eq!(backend.counts.snapshot()[..5], [1, 0, 0, 0, 0]);
    assert!(
        reader
            .verified_head_with_root_location(MAX_HEAD)
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[..2], [2, 1]);
    let catalog = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
    assert!(matches!(
        catalog
            .verified_identity_head_with_root_location(MAX_HEAD)
            .await,
        Err(Error::Unsupported(_))
    ));
    assert_eq!(backend.counts.snapshot()[0], 2);
}

#[tokio::test]
async fn a_warm_identity_root_cannot_mask_damaged_inline_bytes() {
    let authority = identity(&Arc::default(), "tenant");
    authority.initialize_empty().await.unwrap();
    put(&authority, "principal/a", "active").await;
    let first = authority
        .verified_identity_head_with_root_location(MAX_HEAD)
        .await
        .unwrap();
    assert!(first.root_inline);
    let mut head = authority.open_head(&first.bytes).unwrap();
    head.begin_write(&new_id()).unwrap();
    let mut pages = head.pages().clone();
    let bad = pages
        .get_mut(&head.metadata.current.records.digest)
        .unwrap();
    *bad = Bytes::from(vec![0; bad.len()]);
    head.set_pages(pages);
    authority
        .context
        .storage
        .put_raw(
            HEAD,
            head.encode().unwrap(),
            WritePrecondition::MatchesVersion(first.meta.version),
        )
        .await
        .unwrap();
    assert!(matches!(
        authority
            .verified_identity_head_with_root_location(MAX_HEAD)
            .await,
        Err(Error::Invalid(_))
    ));
}

#[tokio::test]
async fn two_rounds_share_pages_and_a_key_budget_even_after_cache_eviction() {
    let backend = Arc::new(Backend::default());
    let writer = identity(&backend, "tenant");
    writer.initialize_empty().await.unwrap();
    let first = put(&writer, "principal/a", "active").await;
    writer.pack().await.unwrap();
    writer.checkpoint().await.unwrap();
    let reader = writer.cold();
    let mut captured = reader.capture_current().await.unwrap();
    assert_eq!(captured.work().head_reads, 1);
    assert_eq!(captured.work().range_reads, 0);
    let subjects = captured.get_many(&["subject/missing"; 16]).await.unwrap();
    assert_eq!(subjects, vec![None; 16]);
    let reads = captured.work().range_reads;
    assert!(reads > 0);
    let authenticated = captured.work().nodes_authenticated;
    *reader.context.cache.lock().unwrap() = Cache::default();
    let second = put(&writer, "principal/a", "disabled").await;
    backend.counts.reset();
    assert!(matches!(
        captured.get_many(&["principal/a"; 17]).await,
        Err(Error::Limit(_))
    ));
    let values = captured.get_many(&["principal/a"; 16]).await.unwrap();
    assert_eq!(values, vec![Some(b"active".to_vec()); 16]);
    assert!(matches!(
        captured.get_many(&["principal/a"]).await,
        Err(Error::Limit(_))
    ));
    assert_eq!(captured.work().range_reads, reads);
    assert_eq!(captured.work().nodes_authenticated, authenticated);
    assert_eq!(backend.counts.snapshot(), [0; 7]);

    let mut next = captured.new_session();
    assert_eq!(next.token(), &first);
    assert_eq!(next.encoded(), captured.encoded());
    assert_eq!(
        next.get_many(&["principal/a"; 32]).await.unwrap(),
        vec![Some(b"active".to_vec()); 32]
    );
    assert_eq!(next.work().head_reads, 0);
    assert_eq!(backend.counts.snapshot()[0], 0);
    assert_eq!(reader.capture_current().await.unwrap().token(), &second);
}

#[tokio::test]
async fn failed_and_cancelled_reads_do_not_refund_identity_keys() {
    let backend = Arc::new(Backend::default());
    let writer = identity(&backend, "tenant");
    writer.initialize_empty().await.unwrap();
    put(&writer, "principal/a", "active").await;
    writer.pack().await.unwrap();
    let mut captured = writer.cold().capture_current().await.unwrap();
    let (reached, _release) = backend.arm("read:/indexed/packs/", false);
    tokio::select! {
        reply = captured.get_many(&["principal/a"; 16]) => panic!("unexpected read: {reply:?}"),
        result = reached => result.unwrap(),
    }
    backend.fail_range.store(true, Ordering::SeqCst);
    assert!(matches!(
        captured.get_many(&["principal/a"; 16]).await,
        Err(Error::Storage(_))
    ));
    backend.fail_range.store(false, Ordering::SeqCst);
    backend.counts.reset();
    assert!(matches!(
        captured.get_many(&["principal/a"]).await,
        Err(Error::Limit(_))
    ));
    assert_eq!(backend.counts.snapshot(), [0; 7]);
}

#[tokio::test]
async fn catalog_capture_still_allows_multiple_batches() {
    let (_, _, authority) = open().await;
    let mut captured = authority.capture_current().await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            captured.get_many(&["kv/missing"; 32]).await.unwrap(),
            vec![None; 32]
        );
    }
    assert_eq!(captured.work().head_reads, 1);
}
