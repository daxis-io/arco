//! The production library refuses a version 4 epoch until every collector reads the hold set.
//!
//! This test links the library without `cfg(test)`. Run it with default and with all features.
//! The last task of PR 1A removes the gate and turns these expectations around.
#![allow(clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use arco_catalog::managed_delta_snapshot::{
    reader_hold_for_disclosure, release_reader_hold, retain_verified_snapshot,
};
use arco_catalog::retention_coordination::{
    RETENTION_MUTATION_EPOCH_PATH, recover_stale_retention_epoch,
};
use arco_catalog::{CatalogError, ControlMvpMaintenanceWorker, StateScope};
use arco_core::canonical_json::to_canonical_bytes;
use arco_core::managed_delta_snapshot::{ManagedDeltaSnapshotObject, ManagedDeltaSnapshotRef};
use arco_core::{DeltaPaths, MemoryBackend, RootStorage, ScopedStorage, WritePrecondition};
use bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

const PLAN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const VERSION_4: [&str; 5] = [
    "epoch-v4-idle.json",
    "epoch-v4-armed-restore.json",
    "epoch-v4-armed-pointer.json",
    "epoch-v4-claimed.json",
    "epoch-v4-armed-hold.json",
];

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// A workspace whose current epoch is the named vector.
async fn workspace(epoch: &str) -> (ScopedStorage, Bytes) {
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/managed_delta_holds/v1"
    );
    let bytes = Bytes::from(std::fs::read(format!("{root}/{epoch}")).expect("epoch vector"));
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")
        .expect("workspace storage");
    write(&storage, RETENTION_MUTATION_EPOCH_PATH, bytes.clone()).await;
    (storage, bytes)
}

async fn write(storage: &ScopedStorage, path: &str, bytes: Bytes) {
    storage
        .put_raw(path, bytes, WritePrecondition::DoesNotExist)
        .await
        .expect("fixture write");
}

async fn assert_refused_and_unchanged<T>(
    result: Result<T, CatalogError>,
    storage: &ScopedStorage,
    before: &Bytes,
    case: &str,
) {
    let Err(error) = result else {
        panic!("{case}: version 4 was accepted");
    };
    assert!(
        error.to_string().contains("version 4 is not readable"),
        "{case}: {error}"
    );
    let after = storage
        .get_raw(RETENTION_MUTATION_EPOCH_PATH)
        .await
        .expect("epoch");
    assert_eq!(&after, before, "{case}");
}

async fn retain(
    storage: &ScopedStorage,
) -> Result<(ManagedDeltaSnapshotRef, String), CatalogError> {
    let table = Uuid::from_u128(1);
    let root = DeltaPaths::legacy(table).table_root().to_string();
    let mut objects = Vec::new();
    for (path, bytes) in [
        ("_delta_log/00000000000000000000.json", b"log".as_slice()),
        ("part-000.parquet", b"data".as_slice()),
    ] {
        write(
            storage,
            &format!("{root}/{path}"),
            Bytes::copy_from_slice(bytes),
        )
        .await;
        objects.push(ManagedDeltaSnapshotObject {
            path: path.into(),
            byte_size: bytes.len() as u64,
            sha256: digest(bytes),
        });
    }
    let mut identity = json!({
        "tenant": "tenant", "workspace": "workspace", "table_id": table, "format": "delta",
        "bundle_version": 1, "delta_version": 0, "byte_size": 7,
        "manifest_sha256": digest(&to_canonical_bytes(&objects).expect("manifest")),
    });
    let snapshot = digest(&to_canonical_bytes(&identity).expect("identity"));
    identity
        .as_object_mut()
        .expect("object")
        .insert("snapshot_id".into(), Value::from(snapshot));
    retain_verified_snapshot(storage, PLAN, Uuid::from_u128(2), identity, objects, None).await
}

async fn collect_page(storage: &ScopedStorage) -> Result<(), CatalogError> {
    let scope = StateScope::new("tenant", "workspace", "catalog");
    ControlMvpMaintenanceWorker::new(storage.clone(), scope)?
        .collect_gc_page_at(chrono::Utc::now(), Vec::new(), None)
        .await
        .map(|_| ())
}

#[tokio::test]
async fn the_operator_override_refuses_version_4() {
    let (storage, _) = workspace("epoch-v2-armed-restore.json").await;
    let recovered = recover_stale_retention_epoch(&RootStorage::from(storage), "gate test").await;
    assert!(recovered.expect("version 2 is readable").is_some());

    for name in VERSION_4 {
        let (storage, before) = workspace(name).await;
        let root = RootStorage::from(storage.clone());
        let result = recover_stale_retention_epoch(&root, "gate test").await;
        assert_refused_and_unchanged(result, &storage, &before, name).await;
    }
}

#[tokio::test]
async fn a_reader_hold_refuses_version_4() {
    let (storage, _) = workspace("epoch-v1-idle.json").await;
    retain(&storage).await.expect("version 1 is readable");

    for name in VERSION_4 {
        let (storage, before) = workspace(name).await;
        let result = retain(&storage).await;
        assert_refused_and_unchanged(result, &storage, &before, name).await;
        let pins = storage.list("retention/pins/").await.expect("pins");
        assert!(pins.is_empty(), "{name}: no hold may be published");
    }
}

/// A hold from before the enrollment is unavailable evidence, not an expired hold.
#[tokio::test]
async fn an_existing_reader_hold_is_unavailable_under_version_4() {
    for name in VERSION_4 {
        let (storage, _) = workspace("epoch-v1-idle.json").await;
        let (reference, pin) = retain(&storage).await.expect("version 1 is readable");
        let disclosed = reader_hold_for_disclosure(&storage, PLAN, &pin, &reference, None).await;
        assert!(disclosed.expect("version 1 is readable").is_some());

        let (_, before) = workspace(name).await;
        storage
            .put_raw(
                RETENTION_MUTATION_EPOCH_PATH,
                before.clone(),
                WritePrecondition::None,
            )
            .await
            .expect("epoch");
        let disclosed = reader_hold_for_disclosure(&storage, PLAN, &pin, &reference, None).await;
        assert_refused_and_unchanged(disclosed, &storage, &before, name).await;
        let released = release_reader_hold(&storage, PLAN, &pin, &reference, None).await;
        assert_refused_and_unchanged(released, &storage, &before, name).await;
    }
}

#[tokio::test]
async fn a_gc_page_refuses_version_4() {
    let (storage, _) = workspace("epoch-v1-idle.json").await;
    collect_page(&storage).await.expect("version 1 is readable");

    for name in VERSION_4 {
        let (storage, before) = workspace(name).await;
        let result = collect_page(&storage).await;
        assert_refused_and_unchanged(result, &storage, &before, name).await;
    }
}
