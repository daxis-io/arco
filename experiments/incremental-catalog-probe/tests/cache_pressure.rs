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

async fn exercise(combined: bool, reuse: bool) -> Vec<serde_json::Value> {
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
            if i >= 9 && !combined {
                let before = authority.cache_stats().unwrap();
                let work = authority.checkpoint().await.unwrap();
                phases.push(json!({"phase":format!("checkpoint-{i:02}"),"work":work,"before":before,"after":authority.cache_stats().unwrap()}));
            }
            let before = authority.cache_stats().unwrap();
            let work = if reuse {
                let (work, next) = authority.pack_with_checkpoint_successor().await.unwrap();
                successor = next;
                work
            } else if combined {
                authority.pack_with_checkpoint().await.unwrap()
            } else {
                authority.pack().await.unwrap()
            };
            if !reuse {
                successor = None;
            }
            phases.push(json!({"phase":format!("pack-{i:02}"),"work":work,"before":before,"after":authority.cache_stats().unwrap()}));
        }
        assert!(authority.cached_bytes().unwrap() <= 2 * 1024 * 1024);
    }
    let stats = authority.cache_stats().unwrap();
    assert_eq!(stats.clear_all_events, 0);
    assert!(stats.peak_charged_bytes <= 2 * 1024 * 1024);
    assert!(phases.iter().all(|p| p["work"]["range_reads"] == 0));
    phases
}

#[tokio::test]
async fn regional_shape_records_capacity_events_and_cold_reads() {
    let phases = exercise(false, false).await;
    if let Ok(path) = std::env::var("ARCO_CACHE_PRESSURE_REPORT") {
        std::fs::write(path,serde_json::to_vec_pretty(&json!({"scope":"memory backend; regional fixture; separate maintenance; LRU","phases":phases})).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn combined_regional_shape_keeps_warm_reads_and_one_selection_per_pack() {
    let phases = exercise(true, false).await;
    let packs: Vec<_> = phases
        .iter()
        .filter(|p| p["phase"].as_str().unwrap().starts_with("pack-"))
        .collect();
    assert_eq!(packs.len(), 24);
    assert_eq!(
        packs
            .iter()
            .map(|p| p["work"]["put_attempts"].as_u64().unwrap())
            .sum::<u64>(),
        // Two each, and a checkpoint object once, when the fixture's pack and
        // fourteen others fill all places but one.
        49
    );
    assert_eq!(
        packs
            .iter()
            .map(|p| p["work"]["head_reads"].as_u64().unwrap())
            .sum::<u64>(),
        24
    );
    if let Ok(path) = std::env::var("ARCO_COMBINED_CACHE_PRESSURE_REPORT") {
        std::fs::write(path,serde_json::to_vec_pretty(&json!({"scope":"memory backend; regional fixture; combined maintenance; LRU","phases":phases})).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn maintenance_successor_removes_all_twenty_three_foreground_head_reads() {
    let phases = exercise(true, true).await;
    let foreground: Vec<_> = phases
        .iter()
        .filter(|p| p["phase"].as_str().unwrap().starts_with("schema-"))
        .collect();
    assert_eq!(foreground.len(), 48);
    assert!(
        foreground
            .iter()
            .all(|p| p["work"]["head_reads"] == 0 && p["work"]["put_attempts"] == 1)
    );
    assert_eq!(
        phases
            .iter()
            .map(|p| p["work"]["put_attempts"].as_u64().unwrap())
            .sum::<u64>(),
        97
    );
    assert_eq!(
        phases
            .iter()
            .map(|p| p["work"]["head_reads"].as_u64().unwrap())
            .sum::<u64>(),
        24
    );
    if let Ok(path) = std::env::var("ARCO_MAINTENANCE_SUCCESSOR_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&json!({"scope":"memory backend; regional fixture; combined maintenance successor; LRU","phases":phases})).unwrap()).unwrap();
    }
}
