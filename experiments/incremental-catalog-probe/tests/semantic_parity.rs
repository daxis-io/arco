//! Observable point/range/history semantics against an independent map model.
#![allow(clippy::unwrap_used, clippy::expect_used)]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_incremental_catalog_probe::{Authority, Error, FIXTURE_ALLOCATION, HEAD, Token};
use serde::Serialize;
use serde_json::json;
use support::Backend;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Cell {
    value: Vec<u8>,
    generation: u64,
    expiry: Option<i64>,
}
type Model = BTreeMap<String, Cell>;

fn initial() -> Model {
    let mut model: Model = (0..64)
        .map(|i| {
            (
                format!("metadata/{i:03}"),
                Cell {
                    value: vec![i as u8, 0, 255],
                    generation: 0,
                    expiry: None,
                },
            )
        })
        .collect();
    for key in ["metadata/~high", "metadata/expiry-shared", "kv/preserved"] {
        model.insert(
            key.into(),
            Cell {
                value: Vec::new(),
                generation: 0,
                expiry: None,
            },
        );
    }
    model
}

async fn verify(authority: &Authority, token: &Token, model: &Model) {
    for key in [
        "metadata/000",
        "metadata/063",
        "metadata/~high",
        "kv/preserved",
        "absent",
    ] {
        assert_eq!(
            authority.get_at(token, key).await.unwrap().0,
            model.get(key).map(|v| v.value.clone())
        );
    }
    for (start, end, limit) in [
        ("metadata/", "~", 128),
        ("metadata/", "metadata0", 7),
        ("metadata/008", "metadata/024", 16),
        ("metadata/~high", "metadata/~high0", 1),
        ("kv/", "kv0", 8),
        ("nothing/", "nothing0", 8),
        ("z", "a", 1),
    ] {
        let all: Vec<_> = model
            .iter()
            .filter(|(key, _)| key.as_str() >= start && key.as_str() < end)
            .map(|(key, cell)| (key.clone(), cell.value.clone()))
            .collect();
        let result = authority.scan_at(token, start, end, limit).await.unwrap();
        assert_eq!(
            result.entries,
            all.iter().take(limit).cloned().collect::<Vec<_>>()
        );
        assert_eq!(result.complete, all.len() <= limit);
    }
}

async fn verify_current_metadata(authority: &Authority, model: &Model) {
    let mut txn = authority.begin_points().await.unwrap();
    for key in [
        "metadata/expiry-shared",
        "metadata/new-000",
        "metadata/~high",
        "metadata/000",
    ] {
        let expected = model
            .get(key)
            .map(|cell| (cell.value.clone(), Some(cell.generation), cell.expiry));
        assert_eq!(txn.get_with_expiry(key).await.unwrap(), expected);
    }
}

async fn run(warm: bool) -> serde_json::Value {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("semantic-parity");
    let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
    let mut model = initial();
    let bootstrap = authority
        .initialize_rows_fixture(
            model
                .iter()
                .map(|(k, v)| (k.clone(), v.value.clone()))
                .collect(),
        )
        .await
        .unwrap();
    let mut cuts = vec![(bootstrap, model.clone())];
    let mut successor = None;
    let mut outcomes = Vec::new();
    for step in 0..24 {
        let writer = if warm {
            authority.clone()
        } else {
            Authority::new(storage.clone(), FIXTURE_ALLOCATION)
        };
        let mut txn = match successor.take() {
            Some(next) => writer.begin_successor(next).unwrap(),
            None => writer.begin_points().await.unwrap(),
        };
        let revision = txn.revision();
        let key = format!("metadata/{:03}", (step * 7) % 64);
        let old = model.get(&key).unwrap();
        let found = txn.get_with_expiry(&key).await.unwrap().unwrap();
        assert_eq!(found, (old.value.clone(), Some(old.generation), old.expiry));
        assert!(txn.get("metadata/missing").await.unwrap().is_none());
        let fresh_key = format!("metadata/new-{step:03}");
        txn.assert_absent(&fresh_key).await.unwrap();
        let writes = [
            (key, vec![step as u8, 0, 255, 128], None),
            (fresh_key, vec![255; step % 17], Some(1)),
            (
                "metadata/~high".to_owned(),
                vec![step as u8; step % 5],
                None,
            ),
            (
                "metadata/expiry-shared".to_owned(),
                vec![step as u8],
                (step % 2 == 0).then_some(1),
            ),
        ];
        for (key, value, expiry) in &writes {
            if let Some(expiry) = expiry {
                txn.put_with_expiry(key, value.clone(), *expiry)
                    .await
                    .unwrap();
            } else {
                txn.put(key, value.clone()).await.unwrap();
            }
            assert_eq!(
                txn.get_with_expiry(key).await.unwrap().unwrap(),
                (value.clone(), None, *expiry)
            );
            model.insert(
                key.clone(),
                Cell {
                    value: value.clone(),
                    generation: revision,
                    expiry: *expiry,
                },
            );
        }
        let (token, work) = if warm {
            let (token, work, next) = txn.publish_successor().await.unwrap();
            successor = next;
            (token, work)
        } else {
            txn.publish().await.unwrap()
        };
        assert_eq!(token.revision(), revision);
        assert_eq!(work.put_attempts, 1);
        // Every acknowledged revision is independently readable before maintenance.
        let fresh = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
        verify(&fresh, &token, &model).await;
        let mut current = fresh.begin_points().await.unwrap();
        for (key, value, expiry) in writes {
            assert_eq!(
                current.get_with_expiry(&key).await.unwrap().unwrap(),
                (value, Some(revision), expiry)
            );
        }
        // Expiry is a retention hint, not a read-visibility deadline.
        outcomes.push(json!({"revision":revision,"state":model}));
        cuts.push((token, model.clone()));
        if step % 2 == 1 {
            let (_, next) = authority.pack_with_checkpoint_successor().await.unwrap();
            successor = if warm { next } else { None };
            let fresh = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
            let (token, snapshot) = cuts.last().unwrap();
            verify(&fresh, token, snapshot).await;
            // new-000 retains its positive expiry through every pack and
            // checkpoint, independently of the toggled shared-key expiry.
            assert_eq!(snapshot["metadata/new-000"].expiry, Some(1));
            verify_current_metadata(&fresh, snapshot).await;
        }
    }
    for (token, snapshot) in &cuts {
        verify(
            &Authority::new(storage.clone(), FIXTURE_ALLOCATION),
            token,
            snapshot,
        )
        .await;
    }
    verify_current_metadata(&Authority::new(storage, FIXTURE_ALLOCATION), &model).await;
    // Both ways to prepare must agree on values, generations and expiry. Versions
    // and commit IDs differ.
    json!({"outcomes":outcomes,"historical_revisions":cuts.len(),"maintenance_selections":12})
}

#[tokio::test]
async fn cold_and_successor_preparation_match_the_independent_model() {
    let oracle = run(false).await;
    assert_eq!(run(true).await, oracle);
    if let Ok(path) = std::env::var("ARCO_SEMANTIC_PARITY_REPORT") {
        std::fs::write(path,serde_json::to_vec_pretty(&json!({
            "scope":"Memory backend; fresh and successor preparation; independent point/range/generation/expiry model; not full indexed-catalog admission",
            "lanes":2,"writes_per_lane":24,"oracle":oracle
        })).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn invalid_expiry_poison_preserves_selected_bytes_and_version() {
    let backend = Arc::new(Backend::default());
    let storage = backend.storage("poison");
    let authority = Authority::new(storage.clone(), FIXTURE_ALLOCATION);
    authority
        .initialize_rows_fixture(BTreeMap::new())
        .await
        .unwrap();
    let bytes = storage.get_raw(HEAD).await.unwrap();
    let version = storage.head_raw(HEAD).await.unwrap().unwrap().version;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put("valid", vec![1]).await.unwrap();
    assert!(matches!(
        txn.put_with_expiry("bad", vec![2], 0).await,
        Err(Error::Invalid(_))
    ));
    assert!(txn.get("valid").await.is_err());
    assert!(txn.put("later", vec![3]).await.is_err());
    backend.counts.reset();
    assert!(txn.publish().await.is_err());
    assert_eq!(backend.counts.snapshot()[4], 0);
    assert_eq!(storage.get_raw(HEAD).await.unwrap(), bytes);
    assert_eq!(
        storage.head_raw(HEAD).await.unwrap().unwrap().version,
        version
    );
    assert!(
        Authority::new(storage, FIXTURE_ALLOCATION)
            .begin_points()
            .await
            .unwrap()
            .get("valid")
            .await
            .unwrap()
            .is_none()
    );
}
