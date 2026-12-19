//! Actual production interpreter over authenticated point transactions.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use arco_catalog::catalog_authority::schema_point_txn::{
    interpret_schema_fixture, schema_fixture_rows,
};
use arco_catalog::{ArcoStateTxn, CatalogError, ControlMvpStateStore, StateScope, TxnOptions};
use arco_core::{MemoryBackend, ScopedStorage};
use arco_incremental_catalog_probe::{Authority, Error};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Arc;
use support::Backend;

#[path = "../examples/support/production.rs"]
mod production;
use production::{Indexed, command, key, rows};

async fn oracle(rows: &BTreeMap<Vec<u8>, Bytes>) -> arco_catalog::ControlMvpTxn {
    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
    let store =
        ControlMvpStateStore::new(storage, StateScope::new("tenant", "workspace", "catalog"))
            .unwrap();
    let mut txn = store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap();
    for (k, v) in rows {
        txn.put(k, v.clone()).await.unwrap();
    }
    txn.commit().await.unwrap();
    store
        .begin_control_txn(TxnOptions::default())
        .await
        .unwrap()
}

fn open_authority(storage: ScopedStorage, framed: bool) -> Authority {
    if framed {
        Authority::new_framed_fixture(storage)
    } else {
        Authority::new(storage)
    }
}

#[tokio::test]
async fn actual_production_codec_matches_control_transaction_and_survives_packing() {
    for framed in [false, true] {
        for owner in [None, Some("principal-id")] {
            let input = schema_fixture_rows(100).unwrap();
            let mut control = oracle(&input).await;
            // Exercise the full production 255-byte name bound, beyond the old probe key limit.
            let name = "雪".repeat(85);
            let expected = interpret_schema_fixture(&mut control, command(&name, owner))
                .await
                .unwrap();
            let backend = Arc::new(Backend::default());
            let authority = open_authority(backend.storage("workspace"), framed);
            let original = authority
                .initialize_rows_fixture(rows(&input))
                .await
                .unwrap();
            backend.counts.reset();
            let mut indexed = Indexed::open(&authority).await.unwrap();
            let response = interpret_schema_fixture(&mut indexed, command(&name, owner))
                .await
                .unwrap();
            assert_eq!(response, expected);
            assert_eq!(indexed.reads.len(), 3);
            assert_eq!(indexed.writes.len(), 2);
            assert_eq!(backend.counts.snapshot()[4], 0);
            let writes = indexed.writes.clone();
            for (k, v) in &writes {
                let oracle_value = control.get(k).await.unwrap().unwrap();
                let indexed_value =
                    arco_catalog::catalog_authority::schema_point_txn::SchemaPointTxn::point_get(
                        &mut indexed,
                        k,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(oracle_value.bytes(), v);
                assert_eq!(indexed_value.bytes(), oracle_value.bytes());
                assert_eq!(indexed_value.generation(), oracle_value.generation());
                assert_eq!(indexed_value.generation(), None);
                assert_eq!(
                    indexed.txn.get(&key(k)).await.unwrap().unwrap().0,
                    v.as_ref()
                );
            }
            let (token, work) = indexed.txn.publish().await.unwrap();
            assert_eq!(work.head_reads, 1);
            assert_eq!(backend.counts.snapshot()[4], 1);
            authority.pack().await.unwrap();
            let fresh = open_authority(backend.storage("workspace"), framed);
            for (k, v) in writes {
                assert!(fresh.get_at(&original, &key(&k)).await.unwrap().0.is_none());
                assert_eq!(
                    fresh.get_at(&token, &key(&k)).await.unwrap().0.unwrap(),
                    v.as_ref()
                );
            }
        }
    }
}

#[tokio::test]
async fn production_schema_preparation_stays_selective_at_one_hundred_thousand_schemas() {
    let mut report = Vec::new();
    for framed in [false, true] {
        for count in [100, 1000, 100_000] {
            let input = schema_fixture_rows(count).unwrap();
            let backend = Arc::new(Backend::default());
            let authority = open_authority(backend.storage("workspace"), framed);
            authority
                .initialize_rows_fixture(rows(&input))
                .await
                .unwrap();
            backend.counts.reset();
            let mut indexed = Indexed::open(&authority).await.unwrap();
            interpret_schema_fixture(
                &mut indexed,
                command("雪 / production", Some("principal-id")),
            )
            .await
            .unwrap();
            assert_eq!(indexed.reads.len(), 3);
            assert_eq!(indexed.writes.len(), 2);
            assert!(indexed.txn.work().rows_examined <= 192);
            let (_, cold) = indexed.txn.publish().await.unwrap();
            let counts = backend.counts.snapshot();
            assert_eq!(&counts[2..5], &[0, 0, 1]);
            assert_eq!(cold.head_reads, counts[0]);
            assert_eq!(cold.range_reads, counts[1]);
            assert_eq!(cold.bytes_read, counts[5]);
            assert!(cold.range_reads <= 24);
            backend.counts.reset();
            let mut warm = Indexed::open(&authority).await.unwrap();
            let mut next = command("another", None);
            next.id = "schema-next-id";
            interpret_schema_fixture(&mut warm, next).await.unwrap();
            let (_, warm_work) = warm.txn.publish().await.unwrap();
            report.push(serde_json::json!({"head_codec":if framed {"framed-v1"} else {"json"},"schemas":count,"cold":cold,"cold_backend":counts,"warm":warm_work,"warm_backend":backend.counts.snapshot()}));
        }
    }
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    if let Ok(path) = std::env::var("ARCO_PRODUCTION_SCHEMA_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn production_errors_match_and_never_publish_partial_candidates() {
    for framed in [false, true] {
        for case in [
            "invalid",
            "missing",
            "dangling",
            "format",
            "occupied",
            "too-large",
        ] {
            let mut input = schema_fixture_rows(0).unwrap();
            let parent_key = input
                .iter()
                .find(|(_, v)| v.starts_with(b"{"))
                .unwrap()
                .0
                .clone();
            match case {
                "missing" => input.clear(),
                "dangling" => {
                    input.remove(&parent_key);
                }
                "format" => {
                    let mut value: serde_json::Value =
                        serde_json::from_slice(&input[&parent_key]).unwrap();
                    value["version"] = 999.into();
                    input.insert(parent_key, Bytes::from(serde_json::to_vec(&value).unwrap()));
                }
                _ => {}
            }
            let mut control = oracle(&input).await;
            let backend = Arc::new(Backend::default());
            let authority = open_authority(backend.storage("workspace"), framed);
            authority
                .initialize_rows_fixture(rows(&input))
                .await
                .unwrap();
            if case == "occupied" {
                let mut seed = Indexed::open(&authority).await.unwrap();
                interpret_schema_fixture(&mut seed, command("new", None))
                    .await
                    .unwrap();
                seed.txn.publish().await.unwrap();
                interpret_schema_fixture(&mut control, command("new", None))
                    .await
                    .unwrap();
            }
            backend.counts.reset();
            let mut indexed = Indexed::open(&authority).await.unwrap();
            let name = if case == "invalid" { "\n" } else { "new" };
            let mut request = command(name, None);
            if case == "too-large" {
                request.description = Some("x".repeat(4096));
            }
            let actual = interpret_schema_fixture(&mut indexed, request).await;
            if case == "too-large" {
                // Production admits this record; the prototype refuses it before publication.
                let mut production_request = command(name, None);
                production_request.description = Some("x".repeat(4096));
                assert!(
                    interpret_schema_fixture(&mut control, production_request)
                        .await
                        .unwrap()
                        .len()
                        > 2048
                );
                assert!(matches!(
                    actual,
                    Err(CatalogError::UnsupportedAuthorityFormat { .. })
                ));
                assert!(indexed.txn.publish().await.is_err());
            } else {
                let expected = interpret_schema_fixture(&mut control, command(name, None))
                    .await
                    .unwrap_err();
                let actual = actual.unwrap_err();
                assert_eq!(actual.to_string(), expected.to_string());
                drop(indexed);
            }
            assert_eq!(backend.counts.snapshot()[4], 0);
        }
    }
}

#[tokio::test]
async fn competing_production_interpreters_and_poisoned_transactions_cannot_publish() {
    for framed in [false, true] {
        let backend = Arc::new(Backend::default());
        let authority = open_authority(backend.storage("workspace"), framed);
        authority
            .initialize_rows_fixture(rows(&schema_fixture_rows(100).unwrap()))
            .await
            .unwrap();
        let mut one = Indexed::open(&authority).await.unwrap();
        let mut two = Indexed::open(&authority).await.unwrap();
        interpret_schema_fixture(&mut one, command("new", None))
            .await
            .unwrap();
        interpret_schema_fixture(&mut two, command("new", None))
            .await
            .unwrap();
        one.txn.publish().await.unwrap();
        assert!(matches!(two.txn.publish().await, Err(Error::Conflict)));
        backend.counts.reset();
        let mut aborted = Indexed::open(&authority).await.unwrap();
        aborted.txn.put("valid", vec![1]).await.unwrap();
        assert!(aborted.txn.put("too-large", vec![1; 4096]).await.is_err());
        assert!(aborted.txn.publish().await.is_err());
        assert_eq!(backend.counts.snapshot()[4], 0);
    }
}

#[tokio::test]
async fn lost_indexed_publication_ack_remains_ambiguous_and_operation_budget_is_enforced() {
    for framed in [false, true] {
        let backend = Arc::new(Backend::default());
        let authority = open_authority(backend.storage("workspace"), framed);
        authority
            .initialize_rows_fixture(rows(&schema_fixture_rows(100).unwrap()))
            .await
            .unwrap();
        let mut indexed = Indexed::open(&authority).await.unwrap();
        interpret_schema_fixture(&mut indexed, command("new", None))
            .await
            .unwrap();
        let writes = indexed.writes.clone();
        let (reached, release) = backend.arm("/head.json", true);
        let pending = tokio::spawn(indexed.txn.publish());
        reached.await.unwrap();
        release.send(()).unwrap();
        assert!(matches!(pending.await.unwrap(), Err(Error::Ambiguous)));
        // A fresh pin can see the durable bytes; there is deliberately no command receipt ACK.
        let mut fresh = authority.begin_points().await.unwrap();
        for (k, v) in writes {
            let (found, generation) = fresh.get(&key(&k)).await.unwrap().unwrap();
            assert_eq!(found, v.as_ref());
            assert_eq!(generation, Some(1));
        }
        backend.counts.reset();
        let mut bounded = authority.begin_points().await.unwrap();
        for _ in 0..32 {
            bounded.get("absent").await.unwrap();
        }
        assert!(matches!(
            bounded.put("new", vec![1]).await,
            Err(Error::Backpressure(_))
        ));
        assert!(bounded.publish().await.is_err());
        assert_eq!(backend.counts.snapshot()[4], 0);
    }
}
