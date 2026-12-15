//! Object-store-backed bounded journal contract tests.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "small deterministic storage contract test"
)]

use std::sync::Arc;

use arco_core::{MemoryBackend, ScopedStorage};
use bytes::Bytes;
use moraine_slatedb_probe::journal::{Change, ObjectJournalAuthority};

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
