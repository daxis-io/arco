//! Supplemental post-publication accounting; no latency or request-budget claim.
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
use arco_incremental_catalog_probe::journal_bytes::{self, HeadByteLedger};
use serde_json::json;
use std::sync::Arc;

fn reconcile(ledger: &HeadByteLedger) {
    let wire = &ledger.wire;
    assert_eq!(
        wire.total,
        wire.fixed_metadata
            + wire.current
            + wire.recent
            + wire.packs
            + wire.archive
            + wire.inline_base64
            + wire.inline_framing
    );
    let categories = [
        &ledger.current_inline,
        &ledger.recent_only_observed,
        &ledger.unclassified_inline,
    ];
    assert_eq!(
        ledger.decoded_inline_bytes,
        categories.iter().map(|p| p.decoded).sum::<usize>()
    );
    for p in categories {
        assert_eq!(
            p.decoded,
            p.current_generation_values
                + p.older_generation_values
                + p.value_encoding_overhead
                + p.metadata_and_framing
        );
    }
    assert_eq!(
        wire.inline_base64,
        ledger.decoded_inline_bytes + ledger.outer_encoding_overhead
    );
}

#[tokio::test]
async fn journal_bytes_reconcile_current_rows_history_and_both_encoding_layers() {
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
    let context = SchemaCommitContext::new(storage.clone());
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
    let mut samples = Vec::new();
    let mut maintenance = Vec::new();
    for i in 0..48 {
        let name = format!("n{i:02}");
        let id = format!("schema-{i:02}");
        let mut command = production::command(&name, None);
        command.id = &id;
        let request = freeze_schema_commit(command, options(&name)).unwrap();
        let pending =
            commit::prepare_successor(&authority, &context, &request, successor.take().unwrap())
                .await
                .unwrap();
        let values: Vec<_> = pending.records.iter().map(|r| r.1.len()).collect();
        let keys: usize = pending.records.iter().map(|r| r.0.len()).sum();
        assert_eq!(values.len(), 4);
        let (result, next) = pending.publish_successor().await.unwrap();
        successor = Some(next);
        // Capture is explicit supplemental I/O after publication, not hidden in Work/ACK.
        let bytes = storage
            .get_raw("experiments/indexed-journal-v3/head.json")
            .await
            .unwrap();
        let before = backend.counts.snapshot();
        let cache = authority.cached_bytes().unwrap();
        let ledger = journal_bytes::inspect(&authority, &bytes).unwrap();
        assert_eq!(backend.counts.snapshot(), before);
        assert_eq!(authority.cached_bytes().unwrap(), cache);
        reconcile(&ledger);
        assert_eq!(ledger.wire.total as u64, result.work.put_bytes);
        assert_eq!(
            ledger.current_inline.current_generation_values,
            values.iter().sum::<usize>()
        );
        assert!(ledger.current_inline.older_generation_values > 0);
        samples.push(json!({"index":i,"new_values":values,"index_key_bytes":keys,"ledger":ledger}));
        if i % 2 == 1 {
            let (_, next) = authority.pack_with_checkpoint_successor().await.unwrap();
            successor = next;
            let bytes = storage
                .get_raw("experiments/indexed-journal-v3/head.json")
                .await
                .unwrap();
            let ledger = journal_bytes::inspect(&authority, &bytes).unwrap();
            reconcile(&ledger);
            assert_eq!(ledger.wire.inline_base64, 0);
            assert_eq!(ledger.decoded_inline_bytes, 0);
            assert!(ledger.external_boundaries > 0);
            if i >= 9 {
                assert!(ledger.wire.archive > 0);
            }
            maintenance.push(ledger);
        }
        if i == 0 {
            let mut noncanonical = bytes.to_vec();
            noncanonical.push(b'\n');
            assert!(journal_bytes::inspect(&authority, &noncanonical).is_err());
            let foreign = Authority::new(backend.storage("other"));
            assert!(journal_bytes::inspect(&foreign, &bytes).is_err());
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let first = value["inline"]
                .as_object()
                .unwrap()
                .values()
                .next()
                .unwrap()
                .as_str()
                .unwrap();
            let corrupt = String::from_utf8(bytes.to_vec()).unwrap().replacen(
                &format!("\"{first}\""),
                "\"AQ==\"",
                1,
            );
            assert!(journal_bytes::inspect(&authority, corrupt.as_bytes()).is_err());
        }
    }
    assert!(samples.iter().any(|s| {
        s["ledger"]["recent_only_observed"]["decoded"]
            .as_u64()
            .unwrap()
            > 0
    }));
    if let Ok(path) = std::env::var("ARCO_JOURNAL_BYTES_REPORT") {
        std::fs::write(path,serde_json::to_vec_pretty(&json!({"scope":"Memory backend; 48 complete-record writes; pure post-capture accounting; 72 explicit supplemental HEAD captures outside mutation Work; no timing or S3 qualification; external boundaries limit reachability classification","samples":samples,"maintenance":maintenance})).unwrap()).unwrap();
    }
}
