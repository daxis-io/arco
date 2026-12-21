//! Selective mutation, exact-revision and adverse-publication acceptance tests.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arco_core::storage::{StorageBackend, WritePrecondition};
use arco_incremental_catalog_probe::{Authority, Error, Schema};
use bytes::Bytes;

use support::Backend;

#[tokio::test]
async fn schema_create_is_selective_and_replay_returns_the_original_revision() {
    let backend = Arc::new(Backend::default());
    let authority = Authority::new(backend.storage("workspace"));
    let original = authority.initialize_fixture("catalog", 100).await.unwrap();
    backend.counts.reset();
    let created = authority
        .create_schema("catalog", "new_schema", "request_1")
        .await
        .unwrap();
    let counts = backend.counts.snapshot();
    assert_eq!(counts[0], 1);
    assert_eq!(counts[2], 0);
    assert_eq!(counts[3], 0);
    assert_eq!(counts[4], 1);
    assert!(created.work.rows_examined <= 160);
    assert_eq!(created.work.head_reads, 1);
    assert_eq!(created.work.range_reads, counts[1]);
    assert_eq!(created.work.put_attempts, 1);
    assert!(!created.duplicate);
    let next = authority
        .create_schema("catalog", "another", "request_2")
        .await
        .unwrap();
    backend.counts.reset();
    let replay = Authority::new(backend.storage("workspace"))
        .create_schema("catalog", "new_schema", "request_1")
        .await
        .unwrap();
    assert_eq!(replay.schema, created.schema);
    assert_eq!(replay.token, created.token);
    assert!(replay.duplicate);
    assert_eq!(backend.counts.snapshot()[4], 0);
    assert!(
        authority
            .create_schema("catalog", "changed", "request_1")
            .await
            .is_err()
    );
    assert!(
        authority
            .create_schema("catalog", "new_schema", "different_request")
            .await
            .is_err()
    );
    let key = "schema/name/catalog/new_schema";
    assert!(authority.get_at(&original, key).await.unwrap().0.is_none());
    assert_eq!(
        authority
            .get_at(&created.token, key)
            .await
            .unwrap()
            .0
            .unwrap(),
        created.schema.id.as_bytes()
    );
    assert_eq!(
        authority.get_at(&next.token, key).await.unwrap().0.unwrap(),
        created.schema.id.as_bytes()
    );
}

#[tokio::test]
async fn packing_keeps_exact_roots_and_supports_a_cold_selective_successor() {
    let backend = Arc::new(Backend::default());
    let authority = Authority::new(backend.storage("workspace"));
    let original = authority.initialize_fixture("catalog", 1000).await.unwrap();
    let mut commits = Vec::new();
    for i in 0..5 {
        commits.push(
            authority
                .create_schema("catalog", &format!("added_{i}"), &format!("request_{i}"))
                .await
                .unwrap(),
        );
    }
    backend.counts.reset();
    let work = authority.pack().await.unwrap();
    assert_eq!(backend.counts.snapshot()[4], 2);
    assert_eq!(work.put_attempts, 2);
    let fresh = Authority::new(backend.storage("workspace"));
    assert!(
        fresh
            .get_at(&original, "schema/name/catalog/added_0")
            .await
            .unwrap()
            .0
            .is_none()
    );
    for (i, created) in commits.iter().enumerate() {
        let row = fresh
            .get_at(&created.token, &format!("schema/row/{}", created.schema.id))
            .await
            .unwrap()
            .0
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Schema>(&row).unwrap(),
            created.schema
        );
        assert!(
            fresh
                .get_at(
                    &created.token,
                    &format!("intent/{:020}/request_{i}", created.token.revision())
                )
                .await
                .unwrap()
                .0
                .is_some()
        );
        assert_eq!(
            created.token.state_digest(),
            commits[i].token.state_digest()
        );
    }
    let replay = fresh
        .create_schema("catalog", "added_0", "request_0")
        .await
        .unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.token, commits[0].token);
    backend.counts.reset();
    let after = Authority::new(backend.storage("workspace"))
        .create_schema("catalog", "after_pack", "after_pack_request")
        .await
        .unwrap();
    assert_eq!(after.token.revision(), 6);
    assert_eq!(backend.counts.snapshot()[4], 1);
    assert!(after.work.range_reads <= 24);
    assert!(fresh.cached_bytes().unwrap() <= 2 * 1024 * 1024);
}

#[tokio::test]
async fn two_prepared_writers_cannot_both_publish_from_one_head() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    let b = Authority::new(backend.storage("workspace"));
    let original = a.initialize_fixture("catalog", 100).await.unwrap();
    let one = a.prepare_create("catalog", "same", "first").await.unwrap();
    let two = b.prepare_create("catalog", "same", "second").await.unwrap();
    let committed = a.publish(one).await.unwrap();
    assert!(matches!(b.publish(two).await, Err(Error::Conflict)));
    assert!(
        a.get_at(&original, "schema/name/catalog/same")
            .await
            .unwrap()
            .0
            .is_none()
    );
    assert_eq!(
        a.get_at(&committed.token, "schema/name/catalog/same")
            .await
            .unwrap()
            .0
            .unwrap(),
        committed.schema.id.as_bytes()
    );
    let alien = a.prepare_create("catalog", "next", "third").await.unwrap();
    assert!(b.publish(alien).await.is_err());
}

#[tokio::test]
async fn lost_ack_with_a_successor_recovers_original_receipt_without_another_put() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 100).await.unwrap();
    backend.counts.reset();
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn({
        let a = a.clone();
        async move { a.create_schema("catalog", "original", "request_1").await }
    });
    reached.await.unwrap();
    let successor = Authority::new(backend.storage("workspace"))
        .create_schema("catalog", "successor", "request_2")
        .await
        .unwrap();
    release.send(()).unwrap();
    let recovered = task.await.unwrap().unwrap();
    let complete = backend.counts.snapshot();
    assert_eq!(
        recovered.work.head_reads + successor.work.head_reads,
        complete[0]
    );
    assert_eq!(
        recovered.work.range_reads + successor.work.range_reads,
        complete[1]
    );
    assert_eq!(
        recovered.work.put_attempts + successor.work.put_attempts,
        complete[4]
    );
    assert_eq!(recovered.token.revision(), 1);
    assert_eq!(successor.token.revision(), 2);
    backend.counts.reset();
    let duplicate = a
        .create_schema("catalog", "original", "request_1")
        .await
        .unwrap();
    assert!(duplicate.duplicate);
    assert_eq!(duplicate.token, recovered.token);
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn failed_submission_stays_ambiguous_and_does_not_publish_state() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    let original = a.initialize_fixture("catalog", 100).await.unwrap();
    backend.fail_head.store(true, Ordering::SeqCst);
    assert!(matches!(
        a.create_schema("catalog", "new", "request").await,
        Err(Error::Ambiguous)
    ));
    assert!(
        a.get_at(&original, "schema/name/catalog/new")
            .await
            .unwrap()
            .0
            .is_none()
    );
    assert_eq!(
        a.create_schema("catalog", "new", "request")
            .await
            .unwrap()
            .token
            .revision(),
        1
    );
}

#[tokio::test]
async fn packer_losing_to_a_successor_leaves_its_uploaded_pack_unselected() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 100).await.unwrap();
    let created = a.create_schema("catalog", "before", "first").await.unwrap();
    let (reached, release) = backend.arm("/packs/", false);
    let task = tokio::spawn({
        let a = a.clone();
        async move { a.pack().await }
    });
    reached.await.unwrap();
    let next = Authority::new(backend.storage("workspace"))
        .create_schema("catalog", "after", "second")
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(matches!(task.await.unwrap(), Err(Error::Conflict)));
    assert!(
        a.get_at(&created.token, "schema/name/catalog/before")
            .await
            .unwrap()
            .0
            .is_some()
    );
    assert!(
        a.get_at(&next.token, "schema/name/catalog/after")
            .await
            .unwrap()
            .0
            .is_some()
    );
    let head = backend
        .inner
        .get("tenant=tenant/workspace=workspace/experiments/indexed-journal-v3/head.json")
        .await
        .unwrap();
    assert!(
        serde_json::from_slice::<serde_json::Value>(&head).unwrap()["packs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn corrupt_selected_page_or_pack_index_fails_without_candidate_writes() {
    for packed in [false, true] {
        let backend = Arc::new(Backend::default());
        let a = Authority::new(backend.storage("workspace"));
        a.initialize_fixture("catalog", 100).await.unwrap();
        if packed {
            a.create_schema("catalog", "first", "first_request")
                .await
                .unwrap();
            a.pack().await.unwrap();
            let objects = backend
                .inner
                .list("tenant=tenant/workspace=workspace/experiments/indexed-journal-v3/packs/")
                .await
                .unwrap();
            let path = &objects[0].path;
            let mut bytes = backend.inner.get(path).await.unwrap().to_vec();
            bytes[0] ^= 1;
            backend
                .inner
                .put(path, Bytes::from(bytes), WritePrecondition::None)
                .await
                .unwrap();
        } else {
            let probe = Authority::new(backend.storage("workspace"));
            probe
                .prepare_create("catalog", "probe", "probe_request")
                .await
                .unwrap();
            let path = backend
                .paths
                .lock()
                .unwrap()
                .iter()
                .find(|p| p.contains("/pages/"))
                .unwrap()
                .clone();
            let mut bytes = backend.inner.get(&path).await.unwrap().to_vec();
            bytes[0] ^= 1;
            backend
                .inner
                .put(&path, Bytes::from(bytes), WritePrecondition::None)
                .await
                .unwrap();
        }
        backend.counts.reset();
        let result = Authority::new(backend.storage("workspace"))
            .create_schema("catalog", "new", "new_request")
            .await;
        assert!(result.is_err());
        assert_eq!(backend.counts.snapshot()[4], 0);
    }
}

#[tokio::test]
async fn wrong_scope_and_forged_revision_are_rejected() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("one"));
    let b = Authority::new(backend.storage("two"));
    let token = a.initialize_fixture("catalog", 1).await.unwrap();
    b.initialize_fixture("catalog", 1).await.unwrap();
    assert!(b.get_at(&token, "catalog/catalog").await.is_err());
    let mut forged = serde_json::to_value(&token).unwrap();
    forged["revision"] = 42.into();
    let forged = serde_json::from_value(forged).unwrap();
    assert!(a.get_at(&forged, "catalog/catalog").await.is_err());
    assert!(a.create_schema("missing", "new", "request").await.is_err());
    assert!(
        a.create_schema("catalog", "../bad", "request")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn schema_create_work_is_bounded_across_one_hundred_to_one_hundred_thousand_schemas() {
    let mut samples = Vec::new();
    for count in [100, 1000, 100_000] {
        let backend = Arc::new(Backend::default());
        let a = Authority::new(backend.storage("workspace"));
        a.initialize_fixture("catalog", count).await.unwrap();
        backend.counts.reset();
        let cold = Authority::new(backend.storage("workspace"));
        let first = cold
            .create_schema("catalog", "added", "request_1")
            .await
            .unwrap();
        let counts = backend.counts.snapshot();
        assert_eq!(counts[0], 1);
        assert_eq!(counts[2], 0);
        assert_eq!(counts[3], 0);
        assert_eq!(counts[4], 1);
        assert!(first.work.range_reads <= 24, "{count}: {:?}", first.work);
        assert!(first.work.rows_examined <= 160, "{count}: {:?}", first.work);
        assert!(first.work.nodes_hashed <= 32, "{count}: {:?}", first.work);
        assert!(counts[5] <= 256 * 1024, "{count}: read {} bytes", counts[5]);
        backend.counts.reset();
        let warm = cold
            .create_schema("catalog", "another", "request_2")
            .await
            .unwrap();
        let warm_counts = backend.counts.snapshot();
        assert_eq!(warm_counts[0], 1);
        assert_eq!(warm_counts[1], 0);
        assert_eq!(warm_counts[4], 1);
        assert!(cold.cached_bytes().unwrap() <= 2 * 1024 * 1024);
        samples.push(serde_json::json!({"unrelated_schemas":count,"cold":first.work,"cold_backend":counts,"warm":warm.work,"warm_backend":warm_counts}));
        let independent = Authority::new(backend.storage("workspace"));
        assert!(
            independent
                .get_at(&first.token, "schema/name/catalog/added")
                .await
                .unwrap()
                .0
                .is_some()
        );
        assert!(
            independent
                .get_at(&first.token, "schema/name/catalog/another")
                .await
                .unwrap()
                .0
                .is_none()
        );
        if count == 100_000 {
            // Exercise the maximum admitted tail, including the failed admission.
            let mut tail = Vec::new();
            for i in 3..=9 {
                backend.counts.reset();
                let next = Authority::new(backend.storage("workspace"))
                    .create_schema("catalog", &format!("tail_{i}"), &format!("request_{i}"))
                    .await;
                let counts = backend.counts.snapshot();
                match next {
                    Ok(next) => {
                        assert!(next.work.range_reads <= 24);
                        assert!(next.work.rows_examined <= 192);
                        assert_eq!(counts[4], 1);
                        tail.push(serde_json::json!({"revision":next.token.revision(),"work":next.work,"backend":counts}));
                    }
                    Err(Error::Backpressure(reason)) => {
                        assert_eq!(counts[4], 0);
                        tail.push(serde_json::json!({"backpressure":reason,"backend":counts}));
                        break;
                    }
                    Err(error) => panic!("unexpected tail failure: {error}"),
                }
            }
            assert!(tail.last().unwrap().get("backpressure").is_some());
            backend.counts.reset();
            let packing = independent.pack().await.unwrap();
            samples.push(serde_json::json!({"unrelated_schemas":count,"maximum_tail":tail,"packing":packing,"packing_backend":backend.counts.snapshot()}));
            backend.counts.reset();
            let after = Authority::new(backend.storage("workspace"))
                .create_schema("catalog", "after_pack", "request_after_pack")
                .await
                .unwrap();
            assert!(after.work.range_reads <= 28);
            assert_eq!(backend.counts.snapshot()[4], 1);
            samples.push(serde_json::json!({"unrelated_schemas":count,"post_pack":after.work,"post_pack_backend":backend.counts.snapshot()}));
        }
    }
    println!("{}", serde_json::to_string_pretty(&samples).unwrap());
    if let Ok(path) = std::env::var("ARCO_INCREMENTAL_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&samples).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn lost_pack_upload_then_retry_accounts_for_matching_immutable_readback() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 100_000).await.unwrap();
    let created = a
        .create_schema("catalog", "before", "request")
        .await
        .unwrap();
    // Verify retry at the largest journal this fixture can admit, not an empty tail.
    let mut backpressured = false;
    for i in 2..=9 {
        match a
            .create_schema("catalog", &format!("fill_{i}"), &format!("fill_{i}"))
            .await
        {
            Ok(_) => {}
            Err(Error::Backpressure(_)) => {
                backpressured = true;
                break;
            }
            Err(error) => panic!("unexpected tail failure: {error}"),
        }
    }
    assert!(backpressured);
    let (reached, release) = backend.arm("/packs/", true);
    let task = tokio::spawn({
        let a = a.clone();
        async move { a.pack().await }
    });
    reached.await.unwrap();
    release.send(()).unwrap();
    assert!(task.await.unwrap().is_err());
    backend.counts.reset();
    let work = a.pack().await.unwrap();
    let counters = backend.counts.snapshot();
    assert_eq!(work.put_attempts, counters[4]);
    assert_eq!(work.head_reads, counters[0]);
    assert_eq!(work.range_reads, counters[1]);
    assert_eq!(work.bytes_read, counters[5]);
    assert_eq!(work.range_reads, 1);
    assert!(work.bytes_read <= (4 * 1024 * 1024 + 1 + 256 * 1024));
    assert!(
        Authority::new(backend.storage("workspace"))
            .get_at(&created.token, "schema/name/catalog/before")
            .await
            .unwrap()
            .0
            .is_some()
    );
}

#[tokio::test]
async fn unselected_mutation_is_invisible_and_an_unrelated_loser_can_retry() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    let b = Authority::new(backend.storage("workspace"));
    let initial = a.initialize_fixture("catalog", 100).await.unwrap();
    let first = a.prepare_create("catalog", "one", "first").await.unwrap();
    let second = b.prepare_create("catalog", "two", "second").await.unwrap();
    assert!(
        b.get_at(&initial, "schema/name/catalog/one")
            .await
            .unwrap()
            .0
            .is_none()
    );
    let one = a.publish(first).await.unwrap();
    assert!(matches!(b.publish(second).await, Err(Error::Conflict)));
    let two = b.create_schema("catalog", "two", "second").await.unwrap();
    assert_eq!(two.token.revision(), 2);
    assert!(
        a.get_at(&one.token, "schema/name/catalog/two")
            .await
            .unwrap()
            .0
            .is_none()
    );
    assert!(
        a.get_at(&two.token, "schema/name/catalog/one")
            .await
            .unwrap()
            .0
            .is_some()
    );
}

#[tokio::test]
async fn tail_backpressure_happens_before_put_and_packing_reopens_admission() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 100).await.unwrap();
    let mut previous = None;
    let mut count = 0;
    loop {
        backend.counts.reset();
        match a
            .create_schema(
                "catalog",
                &format!("added_{count}"),
                &format!("request_{count}"),
            )
            .await
        {
            Ok(outcome) => {
                previous = Some(outcome);
                count += 1;
                assert!(count < 9);
            }
            Err(Error::Backpressure(_)) => {
                assert_eq!(backend.counts.snapshot()[4], 0);
                break;
            }
            Err(e) => panic!("unexpected {e}"),
        }
    }
    let previous = previous.unwrap();
    assert_eq!(count, 7);
    a.pack().await.unwrap();
    let next = Authority::new(backend.storage("workspace"))
        .create_schema("catalog", "after_pack", "new_request")
        .await
        .unwrap();
    assert_eq!(next.token.revision(), previous.token.revision() + 1);
    assert!(
        a.get_at(&previous.token, "schema/name/catalog/after_pack")
            .await
            .unwrap()
            .0
            .is_none()
    );
}

#[tokio::test]
async fn unsupported_native_head_read_fails_closed_without_bracketing_fallback() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 1).await.unwrap();
    backend.counts.reset();
    backend.unsupported_native.store(true, Ordering::SeqCst);
    assert!(matches!(
        a.create_schema("catalog", "new", "request").await,
        Err(Error::Storage(
            arco_core::Error::UnsupportedOperation { .. }
        ))
    ));
    assert_eq!(&backend.counts.snapshot()[..5], &[1, 0, 0, 0, 0]);
}

#[tokio::test]
async fn selected_packed_page_corruption_is_detected_after_a_valid_index() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 100).await.unwrap();
    let created = a.create_schema("catalog", "new", "request").await.unwrap();
    a.pack().await.unwrap();
    let head = backend
        .inner
        .get("tenant=tenant/workspace=workspace/experiments/indexed-journal-v3/head.json")
        .await
        .unwrap();
    let head: serde_json::Value = serde_json::from_slice(&head).unwrap();
    let pack = &head["packs"][0];
    let index_len = pack["index_bytes"].as_u64().unwrap() as usize;
    let path = format!(
        "tenant=tenant/workspace=workspace/{}",
        pack["path"].as_str().unwrap()
    );
    let mut bytes = backend.inner.get(&path).await.unwrap().to_vec();
    let index: serde_json::Value = serde_json::from_slice(&bytes[..index_len]).unwrap();
    let offset = index["nodes"][created.token.state_digest()]["offset"]
        .as_u64()
        .unwrap() as usize;
    bytes[index_len + offset] ^= 1;
    backend
        .inner
        .put(&path, Bytes::from(bytes), WritePrecondition::None)
        .await
        .unwrap();
    backend.counts.reset();
    assert!(
        Authority::new(backend.storage("workspace"))
            .get_at(&created.token, "schema/name/catalog/new")
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn ordered_ranges_prove_exhaustion_and_distinguish_a_truncated_page() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    let original = a.initialize_fixture("catalog", 100).await.unwrap();
    let created = a
        .create_schema("catalog", "added", "request")
        .await
        .unwrap();
    a.pack().await.unwrap();
    let fresh = Authority::new(backend.storage("workspace"));
    let all = fresh
        .scan_at(
            &created.token,
            "schema/name/catalog/",
            "schema/name/catalog0",
            128,
        )
        .await
        .unwrap();
    assert!(all.complete);
    assert_eq!(all.entries.len(), 101);
    let mut expected = std::collections::BTreeMap::new();
    for i in 0..100 {
        expected.insert(
            format!("schema/name/catalog/existing_{i:06}"),
            format!("seed_{i:06}").into_bytes(),
        );
    }
    expected.insert(
        "schema/name/catalog/added".into(),
        created.schema.id.into_bytes(),
    );
    assert_eq!(all.entries, expected.into_iter().collect::<Vec<_>>());
    let first = fresh
        .scan_at(
            &created.token,
            "schema/name/catalog/",
            "schema/name/catalog0",
            10,
        )
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 10);
    assert!(!first.complete);
    let absent = fresh
        .scan_at(
            &original,
            "schema/name/catalog/added",
            "schema/name/catalog/addf",
            10,
        )
        .await
        .unwrap();
    assert!(absent.entries.is_empty());
    assert!(absent.complete);
    let ten = fresh
        .scan_at(
            &original,
            "schema/name/catalog/existing_000010",
            "schema/name/catalog/existing_000020",
            10,
        )
        .await
        .unwrap();
    assert_eq!(ten.entries.len(), 10);
    assert!(ten.complete);
    let reversed = fresh.scan_at(&original, "z", "a", 1).await.unwrap();
    assert!(reversed.complete && reversed.entries.is_empty());
}

#[tokio::test]
async fn missing_selected_input_and_an_unknown_wire_format_fail_before_publication() {
    for missing in [false, true] {
        let backend = Arc::new(Backend::default());
        let a = Authority::new(backend.storage("workspace"));
        a.initialize_fixture("catalog", 100).await.unwrap();
        if missing {
            a.prepare_create("catalog", "probe", "probe_request")
                .await
                .unwrap();
            let path = backend.paths.lock().unwrap()[0].clone();
            backend.inner.delete(&path).await.unwrap();
        } else {
            let path = "tenant=tenant/workspace=workspace/experiments/indexed-journal-v3/head.json";
            let mut value: serde_json::Value =
                serde_json::from_slice(&backend.inner.get(path).await.unwrap()).unwrap();
            value["format"] = "unsupported-format".into();
            backend
                .inner
                .put(
                    path,
                    Bytes::from(serde_json::to_vec(&value).unwrap()),
                    WritePrecondition::None,
                )
                .await
                .unwrap();
        }
        backend.counts.reset();
        assert!(
            Authority::new(backend.storage("workspace"))
                .create_schema("catalog", "new", "request")
                .await
                .is_err()
        );
        assert_eq!(backend.counts.snapshot()[4], 0);
    }
}

#[tokio::test]
async fn cached_pack_directory_is_shared_but_its_complete_reference_is_checked() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    authority.initialize_fixture("catalog", 100).await.unwrap();
    let created = authority
        .create_schema("catalog", "new", "request")
        .await
        .unwrap();
    authority.pack().await.unwrap();
    let reader = Authority::new(storage.clone());
    let key = "schema/name/catalog/new";
    reader.get_at(&created.token, key).await.unwrap();
    backend.counts.reset();
    let (_, work) = reader.get_at(&created.token, key).await.unwrap();
    assert_eq!(work.range_reads, 0);
    assert_eq!(&backend.counts.snapshot()[..5], &[1, 0, 0, 0, 0]);
    let mut head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    let bytes = head["packs"][0]["bytes"].as_u64().unwrap();
    head["packs"][0]["bytes"] = (bytes + 1).into();
    storage
        .put_raw(
            "experiments/indexed-journal-v3/head.json",
            serde_json::to_vec(&head).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(matches!(
        reader.get_at(&created.token, key).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        authority.get_at(&created.token, key).await,
        Err(Error::Invalid(_))
    ));
}

#[tokio::test]
async fn compact_namespace_and_format_refuse_old_experimental_authority() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    storage
        .put_raw(
            "experiments/indexed-journal-v2/head.json",
            Bytes::from_static(b"old-v2"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let authority = Authority::new(storage.clone());
    let token = authority.initialize_fixture("catalog", 1).await.unwrap();
    assert_eq!(
        storage
            .get_raw("experiments/indexed-journal-v2/head.json")
            .await
            .unwrap()
            .as_ref(),
        b"old-v2"
    );
    let mut head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    head["format"] = "arco-indexed-journal-probe-v2".into();
    storage
        .put_raw(
            "experiments/indexed-journal-v3/head.json",
            serde_json::to_vec(&head).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    backend.counts.reset();
    assert!(
        Authority::new(storage)
            .get_at(&token, "catalog/catalog")
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn consolidation_reopens_pack_capacity_without_losing_historical_tokens() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let a = Authority::new(storage.clone());
    a.initialize_fixture("catalog", 100).await.unwrap();
    let mut cuts = Vec::new();
    for i in 0..12 {
        let name = format!("consolidated_{i}");
        cuts.push(a.create_schema("catalog", &name, &name).await.unwrap());
        if i % 2 == 1 {
            if i == 9 {
                backend.counts.reset();
                assert!(matches!(a.pack().await, Err(Error::Backpressure(_))));
                assert_eq!(backend.counts.snapshot()[4], 0);
                backend.counts.reset();
                let work = a.consolidate().await.unwrap();
                assert_eq!(work.head_reads, 1);
                assert_eq!(work.range_reads, 2);
                assert_eq!(work.put_attempts, 2);
                assert_eq!(&backend.counts.snapshot()[..5], &[1, 2, 0, 0, 2]);
                assert!(work.bytes_read <= 256 * 1024 + 8 * 1024 * 1024 + 2);
            }
            // A second merge admits the sixth pack without raising the inventory cap.
            if i == 11 {
                a.consolidate().await.unwrap();
            }
            a.pack().await.unwrap();
        }
    }
    let fresh = Authority::new(storage.clone());
    for cut in cuts {
        assert_eq!(
            fresh
                .get_at(
                    &cut.token,
                    &format!("schema/name/catalog/{}", cut.schema.name)
                )
                .await
                .unwrap()
                .0
                .unwrap(),
            cut.schema.id.as_bytes()
        );
    }
    let head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(head["packs"].as_array().unwrap().len(), 4);
}

#[tokio::test]
async fn consolidation_conflict_keeps_original_selection_and_allows_fresh_retry() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let a = Authority::new(storage.clone());
    a.initialize_fixture("catalog", 100).await.unwrap();
    let first = a.create_schema("catalog", "first", "first").await.unwrap();
    a.pack().await.unwrap();
    a.create_schema("catalog", "second", "second")
        .await
        .unwrap();
    a.pack().await.unwrap();
    let (reached, release) = backend.arm("/packs/", false);
    let task = tokio::spawn({
        let a = a.clone();
        async move { a.consolidate().await }
    });
    reached.await.unwrap();
    let winner = Authority::new(storage.clone())
        .create_schema("catalog", "winner", "winner")
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(matches!(task.await.unwrap(), Err(Error::Conflict)));
    a.consolidate().await.unwrap();
    let fresh = Authority::new(storage);
    for cut in [first, winner] {
        assert!(
            fresh
                .get_at(
                    &cut.token,
                    &format!("schema/name/catalog/{}", cut.schema.name)
                )
                .await
                .unwrap()
                .0
                .is_some()
        );
    }
}

#[tokio::test]
async fn consolidation_refuses_corrupt_selected_pack_before_any_put() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let a = Authority::new(storage.clone());
    a.initialize_fixture("catalog", 100).await.unwrap();
    for name in ["one", "two"] {
        a.create_schema("catalog", name, name).await.unwrap();
        a.pack().await.unwrap();
    }
    let head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    let path = format!(
        "tenant=tenant/workspace=workspace/{}",
        head["packs"][0]["path"].as_str().unwrap()
    );
    let mut bytes = backend.inner.get(&path).await.unwrap().to_vec();
    bytes[0] ^= 1;
    backend
        .inner
        .put(&path, bytes.into(), WritePrecondition::None)
        .await
        .unwrap();
    backend.counts.reset();
    assert!(a.consolidate().await.is_err());
    assert_eq!(backend.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn lost_consolidation_ack_recovers_selection_without_changing_logical_root() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let a = Authority::new(storage.clone());
    a.initialize_fixture("catalog", 100).await.unwrap();
    a.create_schema("catalog", "one", "one").await.unwrap();
    a.pack().await.unwrap();
    let cut = a.create_schema("catalog", "two", "two").await.unwrap();
    a.pack().await.unwrap();
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn({
        let a = a.clone();
        async move { a.consolidate().await }
    });
    reached.await.unwrap();
    release.send(()).unwrap();
    let work = task.await.unwrap().unwrap();
    assert_eq!(work.head_reads, 2);
    assert_eq!(work.put_attempts, 2);
    assert!(
        Authority::new(storage)
            .get_at(&cut.token, "schema/name/catalog/two")
            .await
            .unwrap()
            .0
            .is_some()
    );
}

#[tokio::test]
async fn consolidation_stops_at_existing_retained_root_bound_before_writing() {
    let backend = Arc::new(Backend::default());
    let a = Authority::new(backend.storage("workspace"));
    a.initialize_fixture("catalog", 1).await.unwrap();
    for i in 0..7 {
        let name = format!("full_{i}");
        a.create_schema("catalog", &name, &name).await.unwrap();
    }
    a.pack().await.unwrap();
    a.create_schema("catalog", "next", "next").await.unwrap();
    a.pack().await.unwrap();
    backend.counts.reset();
    assert!(matches!(a.consolidate().await, Err(Error::Backpressure(_))));
    assert_eq!(&backend.counts.snapshot()[..5], &[1, 0, 0, 0, 0]);
}

#[tokio::test]
async fn lost_consolidation_upload_retry_accounts_for_immutable_collision_readback() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let a = Authority::new(storage.clone());
    a.initialize_fixture("catalog", 100).await.unwrap();
    for name in ["one", "two"] {
        a.create_schema("catalog", name, name).await.unwrap();
        a.pack().await.unwrap();
    }
    let (reached, release) = backend.arm("/packs/", true);
    let task = tokio::spawn({
        let a = a.clone();
        async move { a.consolidate().await }
    });
    reached.await.unwrap();
    release.send(()).unwrap();
    assert!(task.await.unwrap().is_err());
    backend.counts.reset();
    let work = a.consolidate().await.unwrap();
    assert_eq!(work.range_reads, 3);
    assert_eq!(work.put_attempts, 2);
    assert_eq!(&backend.counts.snapshot()[..5], &[1, 3, 0, 0, 2]);
    let head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(head["packs"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn checkpoint_exceeds_old_history_capacity_and_preserves_every_exact_token() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    let initial = authority.initialize_fixture("catalog", 100).await.unwrap();
    let mut cuts = Vec::new();
    let mut checkpoints = 0;
    let mut checkpoint_work = Vec::new();
    let mut foreground_work = Vec::new();
    let mut packing_work = Vec::new();
    for i in 0..80 {
        let name = format!("checkpoint_{i}");
        cuts.push(
            authority
                .create_schema("catalog", &name, &name)
                .await
                .unwrap(),
        );
        foreground_work.push(cuts.last().unwrap().work.clone());
        if i >= 4 {
            let before: serde_json::Value = serde_json::from_slice(
                &storage
                    .get_raw("experiments/indexed-journal-v3/head.json")
                    .await
                    .unwrap(),
            )
            .unwrap();
            let expected_index = before["packs"][0]["index_bytes"].as_u64().unwrap();
            backend.ranges.lock().unwrap().clear();
            backend.counts.reset();
            // Fresh maintenance authority must resolve metadata without cached directories.
            let work = Authority::new(storage.clone()).checkpoint().await.unwrap();
            assert_eq!(work.put_attempts, 2);
            assert_eq!(work.head_reads, 1);
            assert_eq!(backend.counts.snapshot()[4], 2);
            assert_eq!(backend.counts.snapshot()[1], work.range_reads);
            assert_eq!(
                backend.counts.read_bytes.load(Ordering::SeqCst),
                work.bytes_read
            );
            assert_eq!(
                backend.counts.write_bytes.load(Ordering::SeqCst),
                work.put_bytes
            );
            for (path, range) in backend.ranges.lock().unwrap().iter() {
                if path.contains("/packs/") {
                    assert_eq!(range, &(0..expected_index));
                } else {
                    assert!(path.contains("/checkpoints/"));
                }
            }
            checkpoint_work.push(work);
            checkpoints += 1;
        }
        packing_work.push(authority.pack().await.unwrap());
    }
    assert_eq!(checkpoints, 76);
    let head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(head["format"], "arco-indexed-journal-probe-v4");
    assert_eq!(head["packs"].as_array().unwrap().len(), 4);
    assert!(serde_json::to_vec(&head).unwrap().len() < 4096);
    if let Ok(path) = std::env::var("ARCO_CHECKPOINT_REPORT") {
        std::fs::write(
            path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "scope":"memory-backend logical accounting; not provider latency or throughput",
                "mutations":80,"pack_publications":80,"checkpoints":checkpoints,
                "final_head_bytes":serde_json::to_vec(&head).unwrap().len(),
                "foreground":foreground_work,"packing":packing_work,"checkpoint":checkpoint_work,
            }))
            .unwrap(),
        )
        .unwrap();
    }
    let fresh = Authority::new(storage);
    assert!(
        fresh
            .get_at(&initial, "catalog/catalog")
            .await
            .unwrap()
            .0
            .is_some()
    );
    for cut in cuts {
        assert_eq!(
            fresh
                .get_at(
                    &cut.token,
                    &format!("schema/name/catalog/{}", cut.schema.name)
                )
                .await
                .unwrap()
                .0
                .unwrap(),
            cut.schema.id.as_bytes()
        );
        let replay = fresh
            .create_schema("catalog", &cut.schema.name, &cut.schema.name)
            .await
            .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.token, cut.token);
    }
}

#[tokio::test]
async fn checkpoint_fences_stale_publication_and_losing_maintenance() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    authority.initialize_fixture("catalog", 10).await.unwrap();
    let first = authority
        .create_schema("catalog", "first", "first")
        .await
        .unwrap();
    authority.pack().await.unwrap();
    let stale = authority
        .prepare_create("catalog", "stale", "stale")
        .await
        .unwrap();
    let (reached, release) = backend.arm("/checkpoints/", false);
    let task = tokio::spawn({
        let authority = authority.clone();
        async move { authority.checkpoint().await }
    });
    reached.await.unwrap();
    let winner = Authority::new(storage.clone())
        .create_schema("catalog", "winner", "winner")
        .await
        .unwrap();
    release.send(()).unwrap();
    assert!(matches!(task.await.unwrap(), Err(Error::Conflict)));
    authority.checkpoint().await.unwrap();
    assert!(matches!(
        authority.publish(stale).await,
        Err(Error::Conflict)
    ));
    let fresh = Authority::new(storage);
    for cut in [first, winner] {
        assert!(
            fresh
                .get_at(
                    &cut.token,
                    &format!("schema/name/catalog/{}", cut.schema.name)
                )
                .await
                .unwrap()
                .0
                .is_some()
        );
    }
}

#[tokio::test]
async fn checkpoint_lost_selection_and_upload_responses_preserve_history() {
    for upload in [false, true] {
        let backend = Arc::new(Backend::default());
        let storage = backend.storage("workspace");
        let authority = Authority::new(storage.clone());
        authority.initialize_fixture("catalog", 10).await.unwrap();
        let first = authority
            .create_schema("catalog", "first", "first")
            .await
            .unwrap();
        authority.pack().await.unwrap();
        let (reached, release) = backend.arm(
            if upload {
                "/checkpoints/"
            } else {
                "/head.json"
            },
            true,
        );
        let task = tokio::spawn({
            let authority = authority.clone();
            async move { authority.checkpoint().await }
        });
        reached.await.unwrap();
        release.send(()).unwrap();
        let result = task.await.unwrap();
        if upload {
            assert!(matches!(result, Err(Error::Storage(_))));
            let work = authority.checkpoint().await.unwrap();
            assert_eq!(work.put_attempts, 2);
            assert!(work.range_reads >= 1); // Existing immutable bundle is compared byte-for-byte.
        } else {
            let work = result.unwrap();
            assert_eq!(work.head_reads, 2);
        }
        let fresh = Authority::new(storage);
        assert!(
            fresh
                .get_at(&first.token, "schema/name/catalog/first")
                .await
                .unwrap()
                .0
                .is_some()
        );
    }
}

#[tokio::test]
async fn checkpoint_corrupt_metadata_and_cross_scope_tokens_fail_closed() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    let initial = authority.initialize_fixture("catalog", 10).await.unwrap();
    authority.pack().await.unwrap();
    authority.checkpoint().await.unwrap();
    let head: serde_json::Value = serde_json::from_slice(
        &storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap(),
    )
    .unwrap();
    let path = head["archive"]["root"]["path"].as_str().unwrap();
    let bytes = storage.get_raw(path).await.unwrap();
    let mut corrupt = bytes.to_vec();
    let offset = head["archive"]["root"]["offset"].as_u64().unwrap() as usize;
    corrupt[offset] ^= 1;
    storage
        .put_raw(path, corrupt.into(), WritePrecondition::None)
        .await
        .unwrap();
    let fresh = Authority::new(storage.clone());
    assert!(fresh.get_at(&initial, "catalog/catalog").await.is_err());
    storage
        .put_raw(path, bytes, WritePrecondition::None)
        .await
        .unwrap();
    let foreign = Authority::new(backend.storage("foreign"));
    let foreign_token = foreign.initialize_fixture("catalog", 10).await.unwrap();
    assert!(
        fresh
            .get_at(&foreign_token, "catalog/catalog")
            .await
            .is_err()
    );
    storage.delete(path).await.unwrap();
    assert!(
        Authority::new(storage)
            .get_at(&initial, "catalog/catalog")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn checkpoint_v4_transition_rejects_mixed_formats_and_prepared_v3_writer() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("workspace");
    let authority = Authority::new(storage.clone());
    authority.initialize_fixture("catalog", 10).await.unwrap();
    authority.pack().await.unwrap();
    let stale = authority
        .prepare_create("catalog", "stale", "stale")
        .await
        .unwrap();
    authority.checkpoint().await.unwrap();
    assert!(matches!(
        authority.publish(stale).await,
        Err(Error::Conflict)
    ));
    let bytes = storage
        .get_raw("experiments/indexed-journal-v3/head.json")
        .await
        .unwrap();
    let head: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let mut invalid = head.clone();
    invalid["format"] = "arco-indexed-journal-probe-v3".into();
    storage
        .put_raw(
            "experiments/indexed-journal-v3/head.json",
            serde_json::to_vec(&invalid).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    backend.counts.reset();
    assert!(
        Authority::new(storage.clone())
            .begin_points()
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
    let mut invalid = head;
    invalid.as_object_mut().unwrap().remove("archive");
    storage
        .put_raw(
            "experiments/indexed-journal-v3/head.json",
            serde_json::to_vec(&invalid).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(Authority::new(storage).begin_points().await.is_err());
}

#[tokio::test]
async fn checkpoint_warm_metadata_reuse_stays_within_shared_cache_budget() {
    let backend = Arc::new(Backend::default());
    let authority = Authority::new(backend.storage("workspace"));
    authority.initialize_fixture("catalog", 10).await.unwrap();
    for name in ["first", "second"] {
        authority
            .create_schema("catalog", name, name)
            .await
            .unwrap();
        authority.pack().await.unwrap();
        backend.counts.reset();
        let work = authority.checkpoint().await.unwrap();
        assert_eq!(work.head_reads, 1);
        assert_eq!(work.range_reads, 0);
        assert_eq!(work.put_attempts, 2);
        assert_eq!(&backend.counts.snapshot()[..5], &[1, 0, 0, 0, 2]);
        assert!(authority.cached_bytes().unwrap() <= 2 * 1024 * 1024);
    }
}
