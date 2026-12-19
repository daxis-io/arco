//! Exact regional fixture shape with local request and cache-pressure accounting.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "../examples/support/commit.rs"]
#[allow(dead_code)]
mod commit;
#[path = "../examples/support/production.rs"]
mod production;
mod support;
use arco_catalog::WriteOptions;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::commit_records::{SchemaCommitContext, freeze_schema_commit};
use arco_catalog::catalog_authority::schema_point_txn::schema_fixture_rows;
use arco_core::{ControlPlaneScope, ScopedStorage, WritePrecondition};
use arco_incremental_catalog_probe::Authority;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn regional_shape_records_capacity_events_and_cold_reads() {
    let backend = Arc::new(support::Backend::default());
    let storage = ScopedStorage::new(backend.clone(), "bench", "diagnostic").unwrap();
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "diagnostic".into(),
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
    let authority = Authority::new(storage.clone());
    authority
        .initialize_rows_fixture(production::rows(&schema_fixture_rows(100).unwrap()))
        .await
        .unwrap();
    let context = SchemaCommitContext::new(storage);
    let options = |key: &str| {
        WriteOptions::default()
            .with_idempotency_key(key)
            .with_caller(CatalogCaller::new(
                "alice",
                ControlPlaneScope::workspace_alias("bench", "diagnostic").unwrap(),
                None,
            ))
    };
    let seed = freeze_schema_commit(production::command("seed", None), options("seed")).unwrap();
    let mut successor = Some(
        commit::prepare_cached(&authority, &context, &seed)
            .await
            .unwrap()
            .publish_successor()
            .await
            .unwrap()
            .1,
    );
    let mut phases = Vec::new();
    for i in 0..48 {
        let name = format!("n{i:02}");
        let id = format!("schema-{i:02}");
        let mut command = production::command(&name, None);
        command.id = &id;
        let request = freeze_schema_commit(command, options(&name)).unwrap();
        let before = authority.cache_stats().unwrap();
        let prepared = if let Some(previous) = successor.take() {
            commit::prepare_successor(&authority, &context, &request, previous)
                .await
                .unwrap()
        } else {
            commit::prepare_cached(&authority, &context, &request)
                .await
                .unwrap()
        };
        let (result, next) = prepared.publish_successor().await.unwrap();
        successor = Some(next);
        phases.push(json!({"phase":format!("schema-{i:02}"),"work":result.work,"before":before,"after":authority.cache_stats().unwrap()}));
        if i % 2 == 1 {
            if i >= 9 {
                let before = authority.cache_stats().unwrap();
                let work = authority.checkpoint().await.unwrap();
                phases.push(json!({"phase":format!("checkpoint-{i:02}"),"work":work,"before":before,"after":authority.cache_stats().unwrap()}));
            }
            let before = authority.cache_stats().unwrap();
            let work = authority.pack().await.unwrap();
            successor = None;
            phases.push(json!({"phase":format!("pack-{i:02}"),"work":work,"before":before,"after":authority.cache_stats().unwrap()}));
        }
        assert!(authority.cached_bytes().unwrap() <= 2 * 1024 * 1024);
    }
    if let Ok(path) = std::env::var("ARCO_CACHE_PRESSURE_REPORT") {
        std::fs::write(path,serde_json::to_vec_pretty(&json!({"scope":"memory backend; same names/caller/batching as regional fixture; backend versions differ","phases":phases})).unwrap()).unwrap();
    }
}
