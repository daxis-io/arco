//! Production command work over a synthetic catalog image; no provider timing.
use super::{
    Arc, ArcoStateTxn, BackendCounts, Bytes, ControlMvpStateStore, CountingBackend, Instant,
    ScopedStorage, StateScope, StorageBackend, TxnOptions, WritePrecondition, durable_maintenance,
    measure_allocations,
};
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::schema_point_txn::schema_fixture_rows;
use arco_catalog::parquet_util::NamespaceRecord;
use arco_catalog::{
    CatalogProjectionNotifier, ControlCatalogAuthority, DurableAuthorityBinding,
    DurableMaintenanceWorker, ProjectionIntentV1, WriteOptions,
};
use arco_core::ControlPlaneScope;
use serde_json::json;

const TENANT: &str = "schema-profile";
const WORKSPACE: &str = "catalog";

struct Quiet;
impl CatalogProjectionNotifier for Quiet {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}
fn storage(backend: Arc<CountingBackend>) -> ScopedStorage {
    ScopedStorage::new(backend, TENANT, WORKSPACE).unwrap()
}
fn scope() -> StateScope {
    StateScope::new(TENANT, WORKSPACE, "catalog")
}
fn authority(storage: &ScopedStorage) -> ControlCatalogAuthority {
    ControlCatalogAuthority::new(storage.clone(), scope())
        .unwrap()
        .with_projection_notifier(Arc::new(Quiet))
}
fn options(key: &str) -> WriteOptions {
    WriteOptions::default()
        .with_idempotency_key(key)
        .with_caller(CatalogCaller::new(
            "alice",
            ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap(),
            None,
        ))
}

async fn image(schemas: usize) -> (Vec<(String, Bytes)>, BackendCounts) {
    let backend = Arc::new(CountingBackend::new(1));
    let storage = storage(backend.clone());
    let store = ControlMvpStateStore::new(storage.clone(), scope()).unwrap();
    let rows: Vec<_> = schema_fixture_rows(schemas).unwrap().into_iter().collect();
    assert!(rows.len() <= 32_000);
    // Bound each transaction's JSON below the existing 4-MiB upload limit.
    // Pad with empty commits to trigger the same production maintenance threshold.
    for ordinal in 0..16 {
        let mut txn = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap();
        for (key, value) in rows.chunks(2000).nth(ordinal).unwrap_or_default() {
            txn.put(key, value.clone()).await.unwrap();
        }
        txn.commit().await.unwrap();
    }
    let worker = DurableMaintenanceWorker::new(
        storage.clone(),
        scope(),
        DurableAuthorityBinding::new([17; 32]),
    )
    .unwrap();
    Box::pin(durable_maintenance::consolidate_pending(&worker))
        .await
        .unwrap()
        .expect("16 setup commits must admit layout consolidation");
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "synthetic-profile".into(),
            drain_attestation: "isolated fixture".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let setup = backend.take();
    let mut image = Vec::new();
    for object in backend.inner.list("").await.unwrap() {
        image.push((
            object.path.clone(),
            backend.inner.get(&object.path).await.unwrap(),
        ));
    }
    (image, setup)
}

#[allow(clippy::too_many_lines)] // Keep counted and supplemental boundaries visible together.
async fn lane(image: &[(String, Bytes)], schemas: usize, warm: bool) -> serde_json::Value {
    let backend = Arc::new(CountingBackend::new(1));
    for (path, bytes) in image {
        backend
            .inner
            .put(path, bytes.clone(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    let storage = storage(backend.clone());
    let writer = authority(&storage);
    if warm {
        writer
            .get_schema("parent", "existing_000000")
            .await
            .unwrap()
            .unwrap();
        writer
            .get_schema("parent", &format!("existing_{:06}", schemas - 1))
            .await
            .unwrap()
            .unwrap();
    }
    let prewarm = backend.take();
    let mut samples = Vec::new();
    let mut originals = Vec::new();
    for ordinal in 0..3 {
        let fresh;
        let writer = if warm {
            &writer
        } else {
            fresh = authority(&storage);
            &fresh
        };
        let name = format!("created-{ordinal}");
        backend.take();
        let start = Instant::now();
        ControlMvpStateStore::start_test_phase_timing();
        let (created, allocations) = measure_allocations(async {
            writer
                .create_schema("parent", &name, None, options(&name))
                .await
        })
        .await;
        let phases = ControlMvpStateStore::finish_test_phase_timing();
        let elapsed_ns = start.elapsed().as_nanos();
        let counts = backend.take();
        let created = NamespaceRecord::try_from(&created.unwrap()).unwrap();
        assert_eq!(created.name, name);
        assert!(phases.values().sum::<u128>() <= elapsed_ns);
        assert!(counts.put_attempts >= 5);
        let verify_start = Instant::now();
        let cold_reader = authority(&storage);
        assert_eq!(
            NamespaceRecord::try_from(
                &cold_reader
                    .get_schema("parent", &name)
                    .await
                    .unwrap()
                    .unwrap()
            )
            .unwrap(),
            created
        );
        let replay = cold_reader
            .create_schema("parent", &name, None, options(&name))
            .await
            .unwrap();
        assert_eq!(NamespaceRecord::try_from(&replay).unwrap(), created);
        let verification = backend.take();
        assert_eq!(verification.put_attempts, 0);
        originals.push(created);
        samples.push(
            json!({"ordinal":ordinal,"elapsed_ns":elapsed_ns,"phase_ns":phases,
            "allocations":allocations,"work":counts,"verification":verification,
            "verification_elapsed_ns":verify_start.elapsed().as_nanos()}),
        );
    }
    // Drain layout maintenance after the foreground samples; charge it separately.
    let worker = DurableMaintenanceWorker::new(
        storage.clone(),
        scope(),
        DurableAuthorityBinding::new([17; 32]),
    )
    .unwrap();
    backend.take();
    let start = Instant::now();
    let maintenance_selected = Box::pin(durable_maintenance::consolidate_pending(&worker))
        .await
        .unwrap()
        .is_some();
    let maintenance_ns = start.elapsed().as_nanos();
    let maintenance = backend.take();
    let fresh = authority(&storage);
    for (ordinal, original) in originals.into_iter().enumerate() {
        let name = format!("created-{ordinal}");
        assert_eq!(
            NamespaceRecord::try_from(&fresh.get_schema("parent", &name).await.unwrap().unwrap())
                .unwrap(),
            original
        );
        assert_eq!(
            NamespaceRecord::try_from(
                &fresh
                    .create_schema("parent", &name, None, options(&name))
                    .await
                    .unwrap()
            )
            .unwrap(),
            original
        );
    }
    let post_maintenance_verification = backend.take();
    assert_eq!(post_maintenance_verification.put_attempts, 0);
    json!({"schemas":schemas,"warm":warm,"prewarm":prewarm,"samples":samples,
        "maintenance_ns":maintenance_ns,"maintenance":maintenance,"maintenance_selected":maintenance_selected,
        "post_maintenance_verification":post_maintenance_verification})
}

pub async fn run() -> serde_json::Value {
    let mut cases = Vec::new();
    for schemas in [100, 1000, 10_000] {
        let (seed, setup) = image(schemas).await;
        cases.push(json!({"schemas":schemas,"setup":setup,
            "cold":Box::pin(lane(&seed,schemas,false)).await,
            "warm":Box::pin(lane(&seed,schemas,true)).await}));
    }
    json!({"backend":"MemoryBackend; production ControlCatalogAuthority format9 entry point",
        "scope":"instrumented release diagnostic; synthetic bulk-seeded records; no HTTP/authorization service/provider latency; projection delivery paused",
        "warm_definition":"same authority warmed with two existing-schema lookups, then reused for three serial creates",
        "cold_definition":"new authority before each create, on the same growing lane history",
        "phase_definition":"exclusive existing cost phases; request is setup/selective reads plus residual unlabelled work and suspension; instrumentation overhead included",
        "limits":"3 samples per lane are diagnostics, not percentiles/throughput qualification; setup/prewarm/verification/drained layout maintenance separate; no GC or projection drain claim",
        "cases":cases})
}
