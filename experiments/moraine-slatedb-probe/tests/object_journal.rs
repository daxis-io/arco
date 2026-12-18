//! Object-store-backed bounded journal contract tests.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "small deterministic storage contract test"
)]

use std::sync::Arc;

use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{MemoryBackend, ScopedStorage};
use bytes::Bytes;
use moraine_slatedb_probe::journal::{Change, ObjectJournalAuthority, ObjectJournalGc};

fn put(key: &str, value: &str) -> Change {
    Change::Put {
        key: key.to_string(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }
}

#[tokio::test]
async fn conditional_head_commit_pack_and_reopen_preserve_exact_history() {
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "object-journal-tenant",
        "object-journal-workspace",
    )
    .expect("scoped storage");
    let authority = ObjectJournalAuthority::new(storage.clone(), "catalog", 2).expect("authority");
    authority.initialize().await.expect("initialize");

    let first = authority
        .commit("create-orders", vec![put("orders", "table-1")])
        .await
        .expect("first commit");
    let second = authority
        .commit("create-customers", vec![put("customers", "table-2")])
        .await
        .expect("second commit");
    assert_eq!(
        authority
            .read_at(&first.token)
            .await
            .expect("first read")
            .len(),
        1
    );
    assert_eq!(
        authority
            .read_at(&second.token)
            .await
            .expect("second read")
            .len(),
        2
    );

    authority.pack(2).await.expect("pack");
    assert_eq!(
        authority
            .read_at(&first.token)
            .await
            .expect("packed first read")
            .len(),
        1
    );
    assert_eq!(
        authority
            .read_at(&second.token)
            .await
            .expect("packed second read")
            .len(),
        2
    );

    let replay = authority
        .commit("create-orders", vec![put("orders", "table-1")])
        .await
        .expect("replay");
    assert!(replay.duplicate);
    assert_eq!(replay.token, first.token);

    let reopened = ObjectJournalAuthority::new(storage, "catalog", 2).expect("reopened");
    reopened.initialize().await.expect("reopen initialize");
    assert_eq!(
        reopened
            .read_at(&first.token)
            .await
            .expect("reopened first read")
            .len(),
        1
    );
    assert_eq!(
        reopened
            .read_at(&second.token)
            .await
            .expect("reopened second read")
            .len(),
        2
    );
}

#[tokio::test]
async fn consolidation_reduces_selected_packs_and_preserves_exact_history() {
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "object-journal-tenant",
        "consolidation",
    )
    .expect("scoped storage");
    let authority = ObjectJournalAuthority::new(storage.clone(), "catalog", 2).expect("authority");
    authority.initialize().await.expect("initialize");

    let mut tokens = Vec::new();
    for revision in 1..=6 {
        let request_id = format!("request-{revision}");
        tokens.push(
            authority
                .commit(&request_id, vec![put(&format!("key-{revision}"), "value")])
                .await
                .expect("commit")
                .token,
        );
        if revision % 2 == 0 {
            authority.pack(2).await.expect("pack");
        }
    }

    authority
        .consolidate_packs()
        .await
        .expect("consolidate packs");
    let reopened = ObjectJournalAuthority::new(storage, "catalog", 2).expect("reopened");
    for token in tokens {
        assert_eq!(
            reopened.read_at(&token).await.expect("exact read").len(),
            token.revision as usize
        );
    }
}

#[tokio::test]
async fn object_journal_refuses_changed_replay_payload() {
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "object-journal-tenant",
        "changed-replay",
    )
    .expect("scoped storage");
    let authority = ObjectJournalAuthority::new(storage, "catalog", 2).expect("authority");
    authority.initialize().await.expect("initialize");
    authority
        .commit("request-1", vec![put("name", "before")])
        .await
        .expect("commit");
    let error = authority
        .commit("request-1", vec![put("name", "after")])
        .await
        .expect_err("changed replay must fail");
    assert!(error.to_string().contains("replay changed its payload"));
}

#[tokio::test]
async fn object_journal_rejects_a_stale_catalog_validation_token() {
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "object-journal-tenant",
        "stale-validation",
    )
    .expect("scoped storage");
    let authority = ObjectJournalAuthority::new(storage, "catalog", 2).expect("authority");
    authority.initialize().await.expect("initialize");
    let stale = authority.latest_token().await.expect("stale token");
    authority
        .commit("request-1", vec![put("name", "first")])
        .await
        .expect("first commit");
    let error = authority
        .commit_at(&stale, "request-2", vec![put("name", "second")])
        .await
        .expect_err("stale validation must fail");
    assert!(error.to_string().contains("logical HEAD changed"));
}

#[tokio::test]
async fn object_gc_fences_writers_and_reclaims_only_unselected_packs() {
    let storage = ScopedStorage::new(
        Arc::new(MemoryBackend::new()),
        "object-journal-tenant",
        "gc-fence",
    )
    .expect("scoped storage");
    let authority = ObjectJournalAuthority::new(storage.clone(), "catalog", 4).expect("authority");
    authority.initialize().await.expect("initialize");
    let first = authority
        .commit("request-1", vec![put("a", "1")])
        .await
        .expect("first commit");
    authority
        .commit("request-2", vec![put("b", "2")])
        .await
        .expect("second commit");
    authority.pack(2).await.expect("selected pack");

    let orphan_path = "journal/v2/packs/orphan.json";
    assert!(matches!(
        storage
            .put_raw(
                orphan_path,
                Bytes::from_static(b"orphan"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("orphan upload"),
        WriteResult::Success { .. }
    ));

    let gc = ObjectJournalGc::new(storage.clone(), "catalog");
    let stale_plan = gc.prepare().await.expect("prepare stale GC");
    authority
        .commit("request-3", vec![put("c", "3")])
        .await
        .expect("write before fence");
    let error = match gc.arm(stale_plan).await {
        Err(error) => error,
        Ok(_) => panic!("stale GC plan must lose the HEAD race"),
    };
    assert!(error.to_string().contains("HEAD changed"));

    let lease = gc
        .arm(gc.prepare().await.expect("prepare GC"))
        .await
        .expect("arm GC");
    drop(lease);
    let restarted_gc = ObjectJournalGc::new(storage.clone(), "catalog");
    let lease = restarted_gc
        .recover()
        .await
        .expect("recover GC")
        .expect("persisted fence");
    let error = authority
        .commit("request-4", vec![put("d", "4")])
        .await
        .expect_err("fenced writer must be blocked");
    assert!(error.to_string().contains("reclamation fence"));
    restarted_gc
        .delete_candidate(&lease, orphan_path)
        .await
        .expect("delete orphan");
    restarted_gc.release(lease).await.expect("release GC");

    assert!(
        storage
            .head_raw(orphan_path)
            .await
            .expect("orphan HEAD")
            .is_none()
    );
    assert_eq!(
        authority
            .read_at(&first.token)
            .await
            .expect("retained exact read")
            .len(),
        1
    );
    authority
        .commit("request-4", vec![put("d", "4")])
        .await
        .expect("writer resumes after GC");
}
