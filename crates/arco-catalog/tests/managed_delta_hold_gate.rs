//! The production library reads a version 4 epoch, because every collector reads the hold set.
//!
//! This test links the library without `cfg(test)`. Run it with default and with all features.
//! Until the last task of PR 1A, the same library refused version 4.
#![allow(clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use arco_catalog::managed_delta_snapshot::{
    reader_hold_for_disclosure, release_reader_hold, retain_verified_snapshot,
};
use arco_catalog::retention_coordination::{
    RETENTION_MUTATION_EPOCH_PATH, log_readable_versions, recover_stale_retention_epoch,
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
const ENROLLMENT: &str = "retention/managed-delta-holds/v1/enrollment.json";
const HOLD_SET: &str = "retention/managed-delta-holds/v1/current.json";
/// Attempts of a hold publication, which stop every other operation.
const HOLD_ATTEMPTS: [&str; 2] = ["epoch-v4-claimed.json", ARMED_HOLD];
/// Its write may still arrive, so only hold recovery may settle it.
const ARMED_HOLD: &str = "epoch-v4-armed-hold.json";

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn vector(name: &str) -> Bytes {
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/managed_delta_holds/v1"
    );
    Bytes::from(std::fs::read(format!("{root}/{name}")).expect("vector"))
}

/// A workspace whose current epoch is the named vector.
async fn workspace(epoch: &str) -> ScopedStorage {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")
        .expect("workspace storage");
    put(&storage, RETENTION_MUTATION_EPOCH_PATH, vector(epoch)).await;
    storage
}

/// An enrolled workspace. Generation 3 of the hold set holds version S1 of table 1.
async fn enrolled(epoch: &str) -> ScopedStorage {
    let storage = workspace(epoch).await;
    put(&storage, ENROLLMENT, vector("enrollment-memory.json")).await;
    put(&storage, HOLD_SET, vector("03-renewed.json")).await;
    storage
}

async fn put(storage: &ScopedStorage, path: &str, bytes: Bytes) {
    storage
        .put_raw(path, bytes, WritePrecondition::None)
        .await
        .expect("fixture write");
}

async fn epoch(storage: &ScopedStorage) -> Value {
    let bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
    serde_json::from_slice(&bytes.expect("epoch")).expect("epoch JSON")
}

/// The refusal must not come from the decoder and must leave the attempt alone.
async fn assert_attempt_kept<T>(
    result: Result<T, CatalogError>,
    storage: &ScopedStorage,
    name: &str,
) {
    let Err(error) = result else {
        panic!("{name}: the attempt was ignored");
    };
    let error = error.to_string();
    assert!(!error.contains("not readable"), "{name}: {error}");
    let after = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await;
    assert_eq!(after.expect("epoch"), vector(name), "{name}");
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
        put(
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
async fn the_operator_override_settles_all_but_an_armed_hold() {
    // A hold publication that is claimed but not armed has sent nothing.
    for name in [
        "epoch-v4-armed-restore.json",
        "epoch-v4-armed-pointer.json",
        "epoch-v4-claimed.json",
    ] {
        let storage = enrolled(name).await;
        let before = epoch(&storage).await;
        let root = RootStorage::from(storage.clone());
        let recovered = recover_stale_retention_epoch(&root, "gate test").await;
        assert!(recovered.expect(name).is_some(), "{name}");
        let after = epoch(&storage).await;
        assert_eq!(after["state"], "IDLE", "{name}");
        assert_eq!(
            after["hold_set_witness"], before["hold_set_witness"],
            "{name}"
        );
    }
    let storage = enrolled(ARMED_HOLD).await;
    let root = RootStorage::from(storage.clone());
    let result = recover_stale_retention_epoch(&root, "gate test").await;
    assert_attempt_kept(result, &storage, ARMED_HOLD).await;
}

#[tokio::test]
async fn a_reader_hold_keeps_working_in_an_enrolled_workspace() {
    let storage = enrolled("epoch-v4-idle.json").await;
    let before = epoch(&storage).await;
    let (reference, pin) = retain(&storage).await.expect("version 4 is readable");
    let disclose =
        async || reader_hold_for_disclosure(&storage, PLAN, &pin, &reference, None).await;
    assert!(disclose().await.expect("live hold").is_some());

    for name in HOLD_ATTEMPTS {
        put(&storage, RETENTION_MUTATION_EPOCH_PATH, vector(name)).await;
        assert_attempt_kept(disclose().await, &storage, name).await;
        let released = release_reader_hold(&storage, PLAN, &pin, &reference, None).await;
        assert_attempt_kept(released, &storage, name).await;
    }

    put(
        &storage,
        RETENTION_MUTATION_EPOCH_PATH,
        vector("epoch-v4-idle.json"),
    )
    .await;
    release_reader_hold(&storage, PLAN, &pin, &reference, None)
        .await
        .expect("release");
    assert!(disclose().await.expect("released hold").is_none());
    let after = epoch(&storage).await;
    assert_eq!(after["hold_set_witness"], before["hold_set_witness"]);
}

#[tokio::test]
async fn a_gc_page_runs_only_with_the_selected_hold_set() {
    let storage = enrolled("epoch-v4-idle.json").await;
    let before = epoch(&storage).await;
    collect_page(&storage).await.expect("version 4 is readable");
    let after = epoch(&storage).await;
    assert_eq!(after["hold_set_witness"], before["hold_set_witness"]);
    assert!(after["epoch"].as_u64() > before["epoch"].as_u64());

    for name in HOLD_ATTEMPTS {
        let storage = enrolled(name).await;
        assert_attempt_kept(collect_page(&storage).await, &storage, name).await;
    }
    // An older hold set would protect too little.
    for (path, bytes) in [
        (HOLD_SET, vector("02-two-owners.json")),
        (ENROLLMENT, Bytes::from_static(b"{}")),
    ] {
        let storage = enrolled("epoch-v4-idle.json").await;
        put(&storage, path, bytes).await;
        assert!(collect_page(&storage).await.is_err(), "{path}");
    }
}

/// The table moved on to S2. The hold still names exactly the files of S1.
#[cfg(feature = "test-utils")]
#[tokio::test]
async fn a_held_version_is_enumerated_under_a_newer_table_head() {
    let storage = enrolled("epoch-v4-idle.json").await;
    arco_catalog::CatalogWriter::new(storage.clone())
        .initialize()
        .await
        .expect("catalog");
    let root = DeltaPaths::legacy(Uuid::from_u128(1))
        .table_root()
        .to_string();
    let first = [
        "_delta_log/00000000000000000000.json",
        "_delta_log/00000000000000000001.json",
        "part-000.parquet",
    ];
    let second = ["_delta_log/00000000000000000002.json", "part-001.parquet"];
    for path in first.iter().chain(&second) {
        put(
            &storage,
            &format!("{root}/{path}"),
            Bytes::from_static(b"x"),
        )
        .await;
    }
    let held = arco_catalog::gc::load_protection_set(&storage, chrono::Utc::now())
        .await
        .expect("protection");
    for path in first {
        assert!(held.protects_object(&format!("{root}/{path}")), "{path}");
    }
    for path in second {
        assert!(!held.protects_object(&format!("{root}/{path}")), "{path}");
    }
}

#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// An operator compares this line of every binary before an enrollment.
#[test]
fn each_binary_logs_the_versions_that_it_reads() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, log_readable_versions);
    let line = String::from_utf8(log.0.lock().expect("log").clone()).expect("text");
    let fields = "retention_epoch=4 hold_enrollment=1 hold_set=1 hold_intent=1";
    assert!(line.contains(fields), "{line}");

    for binary in [
        "arco-api/src/main.rs",
        "arco-api/src/bin/arco_control_store_worker.rs",
        "arco-compactor/src/main.rs",
    ] {
        let path = format!("{}/../{binary}", env!("CARGO_MANIFEST_DIR"));
        let source = std::fs::read_to_string(path).expect("source");
        let call = "arco_catalog::retention_coordination::log_readable_versions();";
        assert_eq!(source.matches(call).count(), 1, "{binary}");
    }
}
