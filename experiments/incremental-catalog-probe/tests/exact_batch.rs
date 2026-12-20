//! One selected exact revision for complete-record readback, never a retention pin.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::sync::Arc;

use arco_incremental_catalog_probe::{Authority, Token};
use support::Backend;

fn open(backend: &Arc<Backend>, framed: bool) -> Authority {
    let storage = backend.storage("workspace");
    if framed {
        Authority::new_framed_fixture(storage)
    } else {
        Authority::new(storage)
    }
}

#[tokio::test]
async fn exact_batch_shares_selection_through_pack_checkpoint_and_restart() {
    for framed in [false, true] {
        let backend = Arc::new(Backend::default());
        let authority = open(&backend, framed);
        let initial = authority.initialize_fixture("catalog", 100).await.unwrap();
        let first = authority
            .create_schema("catalog", "first", "first")
            .await
            .unwrap();
        let keys = [
            "schema/name/catalog/first",
            "missing",
            "catalog/catalog",
            "missing",
        ];
        let expected = vec![
            Some(first.schema.id.as_bytes().to_vec()),
            None,
            Some(b"catalog".to_vec()),
            None,
        ];
        let assert_read = |authority: Authority, token: Token, expected: Vec<Option<Vec<u8>>>| {
            let backend = backend.clone();
            async move {
                backend.counts.reset();
                let (values, work) = authority.get_many_at(&token, &keys).await.unwrap();
                assert_eq!(values, expected);
                assert_eq!(work.head_reads, 1);
                assert_eq!(backend.counts.snapshot()[0], 1);
                assert_eq!(backend.counts.snapshot()[1], work.range_reads);
                assert_eq!(backend.counts.snapshot()[4], 0);
                assert_eq!(work.put_attempts, 0);
                let (single, single_work) = open(&backend, framed)
                    .get_many_at(&token, &[keys[0]])
                    .await
                    .unwrap();
                let (duplicate, duplicate_work) = open(&backend, framed)
                    .get_many_at(&token, &[keys[0], keys[0]])
                    .await
                    .unwrap();
                assert_eq!(duplicate, vec![single[0].clone(); 2]);
                assert_eq!(duplicate_work.head_reads, 1);
                assert_eq!(duplicate_work.range_reads, single_work.range_reads);
                assert_eq!(duplicate_work.bytes_read, single_work.bytes_read);
            }
        };
        assert_read(
            open(&backend, framed),
            first.token.clone(),
            expected.clone(),
        )
        .await;
        authority.pack().await.unwrap();
        assert_read(
            open(&backend, framed),
            first.token.clone(),
            expected.clone(),
        )
        .await;
        for i in 0..3 {
            authority
                .create_schema("catalog", &format!("later_{i}"), &format!("later_{i}"))
                .await
                .unwrap();
            authority.pack().await.unwrap();
        }
        authority.checkpoint().await.unwrap();
        assert_read(open(&backend, framed), first.token.clone(), expected).await;
        assert_read(
            open(&backend, framed),
            initial,
            vec![None, None, Some(b"catalog".to_vec()), None],
        )
        .await;
        // Serialized experiment tokens remain inputs to selected-membership validation.
        let mut forged = serde_json::to_value(&first.token).unwrap();
        forged["logical_id"] = "0".repeat(64).into();
        let forged: Token = serde_json::from_value(forged).unwrap();
        assert!(
            open(&backend, framed)
                .get_many_at(&forged, &keys)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn exact_batch_rejects_invalid_requests_before_io() {
    let backend = Arc::new(Backend::default());
    let authority = open(&backend, false);
    let token = authority.initialize_fixture("catalog", 0).await.unwrap();
    let boundary_key = "x".repeat(1024);
    let keys: Vec<_> = (0..128)
        .map(|i| {
            if i % 2 == 0 {
                "catalog/catalog"
            } else {
                boundary_key.as_str()
            }
        })
        .collect();
    backend.counts.reset();
    let (values, work) = authority.get_many_at(&token, &keys).await.unwrap();
    assert_eq!(values.len(), 128);
    for (i, value) in values.iter().enumerate() {
        assert_eq!(
            value.as_deref(),
            (i % 2 == 0).then_some(b"catalog".as_slice())
        );
    }
    assert_eq!(work.head_reads, 1);
    assert_eq!(backend.counts.snapshot()[0], 1);
    assert_eq!(backend.counts.snapshot()[4], 0);
    backend.counts.reset();
    let oversized = "x".repeat(1025);
    for keys in [vec![], vec!["key"; 129], vec!["valid", &oversized]] {
        assert!(authority.get_many_at(&token, &keys).await.is_err());
    }
    let other = Authority::new(backend.storage("other"));
    assert!(other.get_many_at(&token, &["key"]).await.is_err());
    assert_eq!(backend.counts.snapshot(), [0; 7]);
}

#[tokio::test]
async fn exact_batch_rejects_missing_selected_history_on_a_cold_reader() {
    let backend = Arc::new(Backend::default());
    let authority = open(&backend, false);
    let token = authority.initialize_fixture("catalog", 100).await.unwrap();
    authority
        .create_schema("catalog", "new", "request")
        .await
        .unwrap();
    authority.pack().await.unwrap();
    let keys = ["catalog/catalog", "schema/name/catalog/existing_000001"];
    authority.get_many_at(&token, &keys).await.unwrap();
    let (_, paths) = authority.selected_pack_paths().await.unwrap();
    for path in paths {
        // The selected path is relative to the scoped authority root.
        backend.storage("workspace").delete(&path).await.unwrap();
    }
    backend.counts.reset();
    assert!(
        open(&backend, false)
            .get_many_at(&token, &keys)
            .await
            .is_err()
    );
    assert_eq!(backend.counts.snapshot()[4], 0);
}
