//! Local maintained framing qualification; all supplemental I/O is separate.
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
use arco_catalog::catalog_authority::commit_records::{
    FrozenSchemaCommit, SchemaCommitContext, freeze_schema_commit,
};
use arco_catalog::catalog_authority::schema_point_txn::schema_fixture_rows;
use arco_core::{ControlPlaneScope, ScopedStorage, WritePrecondition};
use arco_incremental_catalog_probe::{Authority, Error, head_frame};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use support::Backend;

const HEAD: &str = "experiments/indexed-journal-v3/head.json";

fn open(storage: ScopedStorage, framed: bool) -> Authority {
    if framed {
        Authority::new_framed_fixture(storage)
    } else {
        Authority::new(storage)
    }
}

async fn fixture(framed: bool) -> (Arc<Backend>, ScopedStorage, Authority) {
    let backend = Arc::new(Backend::default());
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
    let authority = open(storage.clone(), framed);
    authority
        .initialize_rows_fixture(production::rows(&schema_fixture_rows(100).unwrap()))
        .await
        .unwrap();
    (backend, storage, authority)
}

fn request(name: &str, id: &str) -> FrozenSchemaCommit {
    let mut command = production::command(name, None);
    command.id = id;
    freeze_schema_commit(
        command,
        WriteOptions::default()
            .with_idempotency_key(name)
            .with_caller(CatalogCaller::new(
                "alice",
                ControlPlaneScope::workspace_alias("bench", "diagnostic").unwrap(),
                None,
            )),
    )
    .unwrap()
}

fn delta(after: [u64; 7], before: [u64; 7]) -> [u64; 7] {
    std::array::from_fn(|i| after[i] - before[i])
}
fn add(total: &mut [u64; 7], counts: [u64; 7]) {
    for (total, count) in total.iter_mut().zip(counts) {
        *total += count;
    }
}

async fn capture(
    backend: &Backend,
    storage: &ScopedStorage,
    authority: &Authority,
) -> head_frame::Comparison {
    let bytes = storage.get_raw(HEAD).await.unwrap();
    let before = backend.counts.snapshot();
    let cache = authority.cached_bytes().unwrap();
    let comparison = head_frame::inspect(authority, &bytes).unwrap();
    assert_eq!(backend.counts.snapshot(), before);
    assert_eq!(authority.cached_bytes().unwrap(), cache);
    comparison
}

async fn lane(framed: bool) -> Value {
    let (backend, storage, authority) = fixture(framed).await;
    let context = SchemaCommitContext::new(storage.clone());
    let seed = request("seed", "seed");
    let mut successor = Some(
        commit::prepare_cached(&authority, &context, &seed)
            .await
            .unwrap()
            .publish_successor()
            .await
            .unwrap()
            .1,
    );
    backend.counts.reset();
    let mut charged = [0; 7];
    let mut supplemental = [0; 7];
    let mut samples = Vec::new();
    let mut maintenance = Vec::new();
    let mut cuts = Vec::new();
    for i in 0..48 {
        let name = format!("n{i:02}");
        let id = format!("schema-{i:02}");
        let req = request(&name, &id);
        let before = backend.counts.snapshot();
        let pending =
            commit::prepare_successor(&authority, &context, &req, successor.take().unwrap())
                .await
                .unwrap();
        let records = pending.records.clone();
        assert_eq!(records.len(), 4);
        let (result, next) = pending.publish_successor().await.unwrap();
        successor = Some(next);
        let calls = delta(backend.counts.snapshot(), before);
        add(&mut charged, calls);
        assert_eq!(calls[4], 1);
        assert_eq!(calls[4], result.work.put_attempts);
        assert_eq!(calls[6], result.work.put_bytes);
        let before = backend.counts.snapshot();
        let comparison = capture(&backend, &storage, &authority).await;
        assert!(comparison.framed_bytes < comparison.json_bytes);
        assert_eq!(
            result.work.put_bytes,
            if framed {
                comparison.framed_bytes
            } else {
                comparison.json_bytes
            } as u64
        );
        // Fresh authority instances, before any pack selection or background work.
        let fresh = open(storage.clone(), framed);
        for (key, value, _) in &records {
            assert_eq!(
                fresh.get_at(&result.token, key).await.unwrap().0.as_ref(),
                Some(value)
            );
        }
        add(&mut supplemental, delta(backend.counts.snapshot(), before));
        samples.push(json!({"index":i,"work":result.work,"backend":calls,"comparison":comparison}));
        cuts.push((result.token, records, req, result.response));
        if i % 2 == 1 {
            let before = backend.counts.snapshot();
            let (work, next) = authority.pack_with_checkpoint_successor().await.unwrap();
            successor = next;
            let calls = delta(backend.counts.snapshot(), before);
            add(&mut charged, calls);
            assert_eq!(calls[4], work.put_attempts);
            assert_eq!(calls[6], work.put_bytes);
            let before = backend.counts.snapshot();
            let comparison = capture(&backend, &storage, &authority).await;
            assert_eq!(comparison.raw_page_bytes, 0);
            add(&mut supplemental, delta(backend.counts.snapshot(), before));
            maintenance
                .push(json!({"after":i,"work":work,"backend":calls,"comparison":comparison}));
        }
    }
    let before = backend.counts.snapshot();
    for (token, records, req, response) in cuts {
        // Reopen without a warm cache after packing/checkpointing the entire run.
        let fresh = open(storage.clone(), framed);
        for (key, value, expiry) in records {
            assert_eq!(fresh.get_at(&token, &key).await.unwrap().0.unwrap(), value);
            assert_eq!(
                fresh
                    .begin_points()
                    .await
                    .unwrap()
                    .get_with_expiry(&key)
                    .await
                    .unwrap()
                    .unwrap()
                    .2,
                expiry
            );
        }
        let replay =
            commit::execute_cached(&fresh, &SchemaCommitContext::new(storage.clone()), &req)
                .await
                .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.token, token);
        assert_eq!(replay.response, response);
        assert_eq!(replay.work.put_attempts, 0);
    }
    let final_reads = delta(backend.counts.snapshot(), before);
    assert_eq!(final_reads[4], 0);
    add(&mut supplemental, final_reads);
    let total = backend.counts.snapshot();
    assert_eq!(total, std::array::from_fn(|i| charged[i] + supplemental[i]));
    json!({"framed":framed,"samples":samples,"maintenance":maintenance,
        "charged_mutations_and_maintenance":charged,"supplemental_captures_and_checks":supplemental,"observed_total":total})
}

#[tokio::test]
async fn maintained_framing_keeps_exact_records_retries_and_all_storage_accounted() {
    let json = lane(false).await;
    let framed = lane(true).await;
    let report = json!({"scope":"Memory backend; two independent 48-write complete-record lanes; 24 packs each; all maintenance charged; supplemental captures/fresh reads/retries separate; no latency or S3 claim","json":json,"framed":framed});
    if let Ok(path) = std::env::var("ARCO_HEAD_FRAME_REPORT") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn codec_mismatch_rejects_both_directions_without_mutation() {
    for framed in [false, true] {
        let (backend, storage, authority) = fixture(framed).await;
        let before = storage.get_raw(HEAD).await.unwrap();
        backend.counts.reset();
        let wrong = open(storage.clone(), !framed);
        assert!(wrong.begin_points().await.is_err());
        assert!(
            wrong
                .create_schema("catalog", "wrong", "wrong")
                .await
                .is_err()
        );
        assert!(wrong.pack_with_checkpoint().await.is_err());
        assert_eq!(backend.counts.snapshot()[4], 0);
        assert_eq!(storage.get_raw(HEAD).await.unwrap(), before);
        assert!(authority.begin_points().await.is_ok());
    }
}

#[tokio::test]
async fn framed_stale_writers_and_lost_selection_keep_original_results() {
    let (backend, storage, authority) = fixture(true).await;
    let context = SchemaCommitContext::new(storage.clone());
    let req = request("one", "one");
    let pending = commit::prepare_cached(&authority, &context, &req)
        .await
        .unwrap();
    let records = pending.records.clone();
    let loser = commit::prepare_cached(&authority, &context, &request("two", "two"))
        .await
        .unwrap();
    let first = pending.publish().await.unwrap();
    assert!(matches!(loser.publish().await, Err(Error::Conflict)));
    // A failed pre-submission attempt cannot acknowledge or fabricate a receipt.
    backend.fail_head.store(true, Ordering::SeqCst);
    assert!(
        commit::execute_cached(&authority, &context, &request("absent", "absent"))
            .await
            .is_err()
    );
    let replay = commit::execute_cached(&authority, &context, &req)
        .await
        .unwrap();
    assert_eq!(replay.response, first.response);
    assert_eq!(replay.token, first.token);
    let lost = Arc::new(request("lost", "lost"));
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn({
        let authority = authority.clone();
        let storage = storage.clone();
        let lost = lost.clone();
        async move { commit::execute(&authority, &storage, &lost).await }
    });
    reached.await.unwrap();
    let fresh = open(storage.clone(), true);
    let observed = commit::execute(&fresh, &storage, &lost).await.unwrap();
    release.send(()).unwrap();
    let recovered = task.await.unwrap().unwrap();
    assert!(recovered.duplicate);
    assert_eq!(recovered.work.put_attempts, 1);
    assert_eq!(recovered.response, observed.response);
    assert_eq!(recovered.token, observed.token);
    // Accepted maintenance whose response is lost must retain the same history.
    let (reached, release) = backend.arm("/head.json", true);
    let task = tokio::spawn({
        let authority = authority.clone();
        async move { authority.pack_with_checkpoint().await }
    });
    reached.await.unwrap();
    let fresh = open(storage.clone(), true);
    for (key, value, _) in records {
        assert_eq!(
            fresh.get_at(&first.token, &key).await.unwrap().0.unwrap(),
            value
        );
    }
    release.send(()).unwrap();
    assert_eq!(task.await.unwrap().unwrap().head_reads, 2);
    let replay = commit::execute(&open(storage.clone(), true), &storage, &lost)
        .await
        .unwrap();
    assert_eq!(replay.token, recovered.token);
    assert_eq!(replay.response, recovered.response);
}

#[tokio::test]
async fn corrupt_raw_page_is_rejected_by_the_existing_selected_page_authenticator() {
    let (_, storage, authority) = fixture(true).await;
    let req = request("one", "one");
    let pending = commit::prepare(&authority, &storage, &req).await.unwrap();
    let records = pending.records.clone();
    let result = pending.publish().await.unwrap();
    let mut bytes = storage.get_raw(HEAD).await.unwrap().to_vec();
    let n = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
    // Corrupt every raw page in place, preserving all framing, to ensure the
    // selected path encounters a digest mismatch even with a cold cache.
    let metadata: Value = serde_json::from_slice(&bytes[12..12 + n]).unwrap();
    for span in metadata["pages"].as_object().unwrap().values() {
        bytes[12 + n + span["offset"].as_u64().unwrap() as usize] ^= 1;
    }
    storage
        .put_raw(HEAD, bytes.into(), WritePrecondition::None)
        .await
        .unwrap();
    assert!(
        open(storage, true)
            .get_at(&result.token, &records[0].0)
            .await
            .is_err()
    );
}
