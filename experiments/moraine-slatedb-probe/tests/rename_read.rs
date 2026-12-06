//! Rename read-path contracts for the hot-cell projection, against the real
//! `ControlCatalogAuthority` / `ControlMvpStateStore` on a scoped
//! `MemoryBackend`, plus the opt-in matched benchmark (`#[ignore]`).

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::too_many_lines,
    reason = "contract tests and the opt-in benchmark report keep setup explicit"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arco_catalog::{
    CatalogProjectionNotifier, ControlCatalogAuthority, ProjectionIntentV1,
    RegisterTableInSchemaRequest, WriteOptions,
};
use arco_core::storage::{
    ClassifiedBytes, ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition,
    WriteResult,
};
use async_trait::async_trait;
use bytes::Bytes;
use moraine_slatedb_probe::ProbeError;
use moraine_slatedb_probe::backend::{KvBackend, KvOp, KvSnapshot, MapBackend, SlateBackend};
use moraine_slatedb_probe::keys::{TableRow, table_name_index_key, table_object_key};
use moraine_slatedb_probe::oracle::{CatalogFixture, PinnedRename, lookup_with};
use moraine_slatedb_probe::projection::{
    ApplyOutcome, CatchUp, FallbackReason, Freshness, HotCellProjection, Lookup, ReadRouter,
    Revision, Served,
};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

const TENANT: &str = "probe-tenant";

fn memory_store() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

async fn slate_backend() -> SlateBackend {
    SlateBackend::open("probe/hot-cell", memory_store())
        .await
        .expect("open slatedb")
}

fn router<B: KvBackend>(fixture: &CatalogFixture, backend: B) -> ReadRouter<B> {
    ReadRouter::new(
        HotCellProjection::new(backend, &fixture.scope, &fixture.schema_id),
        fixture.oracle.clone(),
    )
}

/// The projection holds exactly the authority's table names and rows at
/// exactly `token`, with a contiguous lineage from its base.
async fn assert_projection_equals_authority<B: KvBackend>(
    router: &ReadRouter<B>,
    fixture: &CatalogFixture,
    token: &arco_catalog::StateToken,
) {
    let (watermark, projected) = router
        .projection()
        .materialized()
        .await
        .expect("projection");
    let watermark = watermark.expect("seeded");
    assert_eq!(watermark.revision, Revision::of(token));
    assert!(!watermark.needs_rebuild);
    let authority: BTreeMap<String, TableRow> = fixture
        .oracle
        .scan_tables_at(token, &fixture.schema_id)
        .await
        .expect("authority scan")
        .into_iter()
        .map(|entry| (entry.name, entry.row))
        .collect();
    assert_eq!(projected, authority);
}

async fn lookup<B: KvBackend>(
    router: &ReadRouter<B>,
    fixture: &CatalogFixture,
    name: &str,
    freshness: &Freshness,
) -> Lookup {
    router
        .lookup(&fixture.schema_id, name, freshness)
        .await
        .expect("lookup")
}

/// Asserts a lookup's path and that its answer equals the exact Arco read at
/// the revision it reports.
async fn assert_lookup<B: KvBackend>(
    router: &ReadRouter<B>,
    fixture: &CatalogFixture,
    name: &str,
    freshness: &Freshness,
    served: Served,
    expect_row: bool,
) -> Lookup {
    let result = lookup(router, fixture, name, freshness).await;
    assert_eq!(result.served, served, "{name} at {freshness:?}");
    assert_eq!(result.row.is_some(), expect_row, "{name} at {freshness:?}");
    let exact = match served {
        Served::Projection => match freshness {
            // A hit reports the watermark revision; compare at that revision.
            Freshness::Exact(token) | Freshness::AtLeast(token)
                if Revision::of(token) == result.revision =>
            {
                token.clone()
            }
            _ => fixture.token().await.expect("head"),
        },
        Served::Arco(_) => freshness.token().clone(),
    };
    assert_eq!(Revision::of(&exact), result.revision);
    let oracle = fixture
        .oracle
        .lookup_at(&exact, &fixture.schema_id, name)
        .await
        .expect("oracle");
    assert_eq!(
        result.row, oracle,
        "{name}: projection and exact Arco read disagree"
    );
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_key_encoding_matches_authority_ids_and_rows() {
    let fixture = CatalogFixture::new(TENANT, "keys").await.expect("fixture");
    let orders = fixture.register("orders").await.expect("orders");
    let customers = fixture.register("customers").await.expect("customers");
    let rename = fixture
        .rename_pinned("orders", "orders_v2")
        .await
        .expect("rename");
    let PinnedRename { advance, table } = rename;
    assert_eq!(table.id, orders.id);
    assert_eq!(table.name, "orders_v2");
    assert_eq!(table.namespace_id, fixture.schema_id);
    assert_eq!(
        advance.post().logical_sequence(),
        advance.pre().logical_sequence() + 1
    );

    let schema = fixture.schema_id.as_str();
    let pre = fixture.oracle.reader_at(advance.pre()).await.expect("pre");
    let post = fixture
        .oracle
        .reader_at(advance.post())
        .await
        .expect("post");
    let id = |bytes: Option<Bytes>| bytes.map(|value| String::from_utf8(value.to_vec()).unwrap());

    // The derived index keys resolve to the ids the catalog API returned.
    let old_key = table_name_index_key(schema, "orders");
    let new_key = table_name_index_key(schema, "orders_v2");
    assert_eq!(
        id(pre.get(&old_key).await.unwrap()),
        Some(orders.id.clone())
    );
    assert_eq!(id(pre.get(&new_key).await.unwrap()), None);
    assert_eq!(id(post.get(&old_key).await.unwrap()), None);
    assert_eq!(
        id(post.get(&new_key).await.unwrap()),
        Some(orders.id.clone())
    );
    assert_eq!(
        id(post
            .get(&table_name_index_key(schema, "customers"))
            .await
            .unwrap()),
        Some(customers.id.clone())
    );

    // The derived object key holds the row, renamed in place under its stable id.
    for (reader, name) in [(&pre, "orders"), (&post, "orders_v2")] {
        let bytes = reader
            .get(&table_object_key(&orders.id))
            .await
            .unwrap()
            .expect("row");
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["id"], orders.id.as_str());
        assert_eq!(json["schemaId"], schema);
        assert_eq!(json["name"], name);
        assert_eq!(json["location"], "memory://probe/orders");
    }
    assert_eq!(
        lookup_with(post.as_ref(), schema, "orders_v2")
            .await
            .unwrap()
            .map(|row| (row.id, row.name)),
        Some((orders.id.clone(), "orders_v2".to_string()))
    );

    // Every authority key under the schema prefix round-trips through the
    // probe's decoder (scan_tables_at rejects any that does not).
    let scanned = fixture
        .oracle
        .scan_tables_at(advance.post(), schema)
        .await
        .expect("scan");
    assert_eq!(
        scanned
            .iter()
            .map(|entry| (entry.name.as_str(), entry.row.id.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("customers", customers.id.as_str()),
            ("orders_v2", orders.id.as_str())
        ]
    );
    for entry in &scanned {
        assert_eq!(entry.index_key, table_name_index_key(schema, &entry.name));
    }

    // Cross-check only: the current-head API returns the same stable id. It
    // is not the exact-revision oracle.
    let head = fixture
        .table_at_head("orders_v2")
        .await
        .unwrap()
        .expect("head table");
    assert_eq!(head.id, orders.id);
}

/// Frozen pre-rename projection -> fallback at the new revision; catch-up ->
/// hits including authoritative negatives; old exact revision -> fallback to
/// the old pinned state; at-least old -> the newer snapshot.
async fn frozen_then_caught_up<B: KvBackend>(backend: B) {
    let label = backend.label();
    let fixture = CatalogFixture::new(TENANT, &format!("rename-{label}"))
        .await
        .expect("fixture");
    for name in ["alpha", "beta", "orders"] {
        fixture.register(name).await.expect("register");
    }
    let t0 = fixture.token().await.expect("t0");
    let router = router(&fixture, backend);
    let seeded = router.rebuild_at(&t0).await.expect("seed");
    assert_eq!(seeded.tables, 3);
    assert_projection_equals_authority(&router, &fixture, &t0).await;

    let PinnedRename { advance, table } = fixture
        .rename_pinned("orders", "orders_v2")
        .await
        .expect("rename");
    assert_eq!(Revision::of(advance.pre()), Revision::of(&t0));
    let post = advance.post().clone();

    // Frozen projection at t0: exact revision hits at t0 itself.
    let t0_exact = Freshness::Exact(t0.clone());
    assert_lookup(
        &router,
        &fixture,
        "orders",
        &t0_exact,
        Served::Projection,
        true,
    )
    .await;
    assert_lookup(
        &router,
        &fixture,
        "orders_v2",
        &t0_exact,
        Served::Projection,
        false,
    )
    .await;

    // Required new revision: both modes fall back and agree with Arco: the
    // new name resolves, the old one does not.
    for freshness in [
        Freshness::Exact(post.clone()),
        Freshness::AtLeast(post.clone()),
    ] {
        let behind = Served::Arco(FallbackReason::WatermarkBehind);
        let new = assert_lookup(&router, &fixture, "orders_v2", &freshness, behind, true).await;
        assert_eq!(new.row.unwrap().id, table.id);
        assert_lookup(&router, &fixture, "orders", &freshness, behind, false).await;
    }
    assert_eq!(router.stats().fallbacks(FallbackReason::WatermarkBehind), 4);

    // Catch up from the authoritative pinned post snapshot.
    assert!(matches!(
        router.apply(&advance).await.expect("apply"),
        ApplyOutcome::Applied { .. }
    ));
    assert_projection_equals_authority(&router, &fixture, &post).await;
    assert_eq!(
        router.apply(&advance).await.expect("replay"),
        ApplyOutcome::AlreadyApplied
    );

    // Same lookups now hit, including the authoritative negatives.
    router.stats().reset();
    for freshness in [
        Freshness::Exact(post.clone()),
        Freshness::AtLeast(post.clone()),
    ] {
        let hit = Served::Projection;
        let new = assert_lookup(&router, &fixture, "orders_v2", &freshness, hit, true).await;
        assert_eq!(new.revision, Revision::of(&post));
        assert_eq!(new.row.unwrap().id, table.id);
        assert_lookup(&router, &fixture, "orders", &freshness, hit, false).await;
        assert_lookup(
            &router,
            &fixture,
            "never_registered",
            &freshness,
            hit,
            false,
        )
        .await;
        assert_lookup(&router, &fixture, "alpha", &freshness, hit, true).await;
    }
    assert_eq!(router.stats().hits(), 8);
    assert_eq!(router.stats().total_fallbacks(), 0);

    // Exact old revision with only a newer projection: fall back to the old
    // pinned Arco state, never infer it from the newer watermark.
    let mismatch = Served::Arco(FallbackReason::ExactMismatch);
    let old = assert_lookup(&router, &fixture, "orders", &t0_exact, mismatch, true).await;
    assert_eq!(old.revision, Revision::of(&t0));
    assert_eq!(old.row.unwrap().name, "orders");
    assert_lookup(&router, &fixture, "orders_v2", &t0_exact, mismatch, false).await;

    // At-least the old revision accepts the newer snapshot, and says so.
    let at_least_t0 = Freshness::AtLeast(t0.clone());
    let newer = assert_lookup(
        &router,
        &fixture,
        "orders_v2",
        &at_least_t0,
        Served::Projection,
        true,
    )
    .await;
    assert_eq!(newer.revision, Revision::of(&post));
    assert!(newer.revision.logical_sequence > t0.logical_sequence());
    let gone = lookup(&router, &fixture, "orders", &at_least_t0).await;
    assert_eq!((gone.served, gone.row), (Served::Projection, None));
    assert_eq!(router.stats().fallbacks(FallbackReason::ExactMismatch), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn btreemap_frozen_projection_falls_back_then_catches_up() {
    frozen_then_caught_up(MapBackend::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_frozen_projection_falls_back_then_catches_up() {
    frozen_then_caught_up(slate_backend().await).await;
}

/// A skipped revision is never applied: the projection is durably marked,
/// every read falls back (even one the stale data could answer), advances
/// are refused, and one atomic rebuild restores hits.
async fn gap_fails_closed_until_rebuilt<B: KvBackend>(backend: B) {
    let label = backend.label();
    let fixture = CatalogFixture::new(TENANT, &format!("gap-{label}"))
        .await
        .expect("fixture");
    for name in ["alpha", "beta", "gamma"] {
        fixture.register(name).await.expect("register");
    }
    let t0 = fixture.token().await.expect("t0");
    let router = router(&fixture, backend);
    router.rebuild_at(&t0).await.expect("seed");
    let first = fixture
        .rename_pinned("alpha", "alpha_1")
        .await
        .expect("r1")
        .advance;
    let second = fixture
        .rename_pinned("beta", "beta_1")
        .await
        .expect("r2")
        .advance;
    let t2 = second.post().clone();

    let gap = router.apply(&second).await;
    assert!(matches!(gap, Err(ProbeError::Gap(_))), "{gap:?}");
    let marked = router.projection().watermark().await.unwrap().unwrap();
    assert!(marked.needs_rebuild);
    assert_eq!(marked.revision, Revision::of(&t0), "data stays at t0");

    let closed = Served::Arco(FallbackReason::NeedsRebuild);
    assert_lookup(
        &router,
        &fixture,
        "alpha",
        &Freshness::Exact(t0.clone()),
        closed,
        true,
    )
    .await;
    assert_lookup(
        &router,
        &fixture,
        "beta_1",
        &Freshness::AtLeast(t0.clone()),
        closed,
        false,
    )
    .await;
    assert!(matches!(
        router.apply(&first).await,
        Err(ProbeError::NeedsRebuild)
    ));

    let rebuilt = router.rebuild_at(&t2).await.expect("rebuild");
    assert_eq!(rebuilt.tables, 3);
    assert_projection_equals_authority(&router, &fixture, &t2).await;
    let exact = Freshness::Exact(t2.clone());
    assert_lookup(
        &router,
        &fixture,
        "alpha_1",
        &exact,
        Served::Projection,
        true,
    )
    .await;
    assert_lookup(
        &router,
        &fixture,
        "alpha",
        &exact,
        Served::Projection,
        false,
    )
    .await;
    assert_lookup(
        &router,
        &fixture,
        "beta_1",
        &exact,
        Served::Projection,
        true,
    )
    .await;
    // t1 predates the rebuild base, so the lineage cannot vouch for it.
    let unknown = Served::Arco(FallbackReason::LineageUnknown);
    assert_lookup(
        &router,
        &fixture,
        "alpha_1",
        &Freshness::AtLeast(first.post().clone()),
        unknown,
        true,
    )
    .await;
    assert_eq!(
        router.apply(&second).await.unwrap(),
        ApplyOutcome::AlreadyApplied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn btreemap_revision_gap_fails_closed_until_atomic_rebuild() {
    gap_fails_closed_until_rebuilt(MapBackend::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_revision_gap_fails_closed_until_atomic_rebuild() {
    gap_fails_closed_until_rebuilt(slate_backend().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_scope_and_uncovered_schema_never_hit() {
    let fixture = CatalogFixture::new(TENANT, "scope-a").await.expect("a");
    let other = CatalogFixture::new(TENANT, "scope-b").await.expect("b");
    fixture.register("alpha").await.expect("alpha");
    other.register("alpha").await.expect("other alpha");
    let router = router(&fixture, slate_backend().await);
    let token = fixture.token().await.expect("token");
    router.rebuild_at(&token).await.expect("seed");

    // A token of another scope: the projection refuses and the exact Arco
    // read rejects the token, so the lookup fails closed.
    let foreign = other.token().await.expect("foreign");
    assert_eq!(foreign.logical_sequence(), token.logical_sequence());
    let result = router
        .lookup(
            &fixture.schema_id,
            "alpha",
            &Freshness::Exact(foreign.clone()),
        )
        .await;
    assert!(matches!(result, Err(ProbeError::Arco(_))), "{result:?}");
    assert_eq!(router.stats().fallbacks(FallbackReason::ScopeMismatch), 1);
    assert_eq!(router.stats().hits(), 0);

    // Advances and rebuilds of another scope are refused without touching
    // the projection.
    let advance = other.register_pinned("beta").await.expect("other advance");
    assert!(matches!(
        router.apply(&advance).await,
        Err(ProbeError::Invariant(_))
    ));
    assert!(matches!(
        router.rebuild_at(&foreign).await,
        Err(ProbeError::Invariant(_))
    ));
    assert_projection_equals_authority(&router, &fixture, &token).await;

    // A schema the projection does not cover falls back to Arco.
    let uncovered = router
        .lookup(&other.schema_id, "alpha", &Freshness::Exact(token.clone()))
        .await
        .expect("uncovered");
    assert_eq!(
        uncovered.served,
        Served::Arco(FallbackReason::OutOfCoverage)
    );
    assert_eq!(uncovered.row, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn layout_maintenance_republish_is_a_lineage_change_not_an_advance() {
    let fixture = CatalogFixture::new(TENANT, "maintenance")
        .await
        .expect("fixture");
    fixture.register("alpha").await.expect("alpha");
    let t0 = fixture.token().await.expect("t0");
    let router = router(&fixture, slate_backend().await);
    router.rebuild_at(&t0).await.expect("seed");

    // Apply contiguous single-table advances until the authority requests
    // layout maintenance and the fixture publishes it.
    let mut published = false;
    for index in 0..40 {
        let advance = fixture
            .register_pinned(&format!("m_{index:02}"))
            .await
            .expect("register");
        router.apply(&advance).await.expect("contiguous advance");
        if fixture.maintain_if_requested().await.expect("maintenance") {
            published = true;
            break;
        }
    }
    assert!(published, "maintenance was never requested");

    // Same logical sequence, new manifest id: not the projected revision.
    let head = fixture.token().await.expect("head");
    let watermark = router.projection().watermark().await.unwrap().unwrap();
    assert_eq!(head.logical_sequence(), watermark.revision.logical_sequence);
    assert_ne!(head.authority_manifest_id(), watermark.revision.manifest_id);
    let mismatch = Served::Arco(FallbackReason::ExactMismatch);
    assert_lookup(
        &router,
        &fixture,
        "m_00",
        &Freshness::Exact(head.clone()),
        mismatch,
        true,
    )
    .await;
    let unknown = Served::Arco(FallbackReason::LineageUnknown);
    assert_lookup(
        &router,
        &fixture,
        "m_00",
        &Freshness::AtLeast(head.clone()),
        unknown,
        true,
    )
    .await;

    // The next commit's pre token is the republished manifest: a gap.
    let next = fixture.register_pinned("after").await.expect("next");
    assert_eq!(Revision::of(next.pre()), Revision::of(&head));
    assert!(matches!(router.apply(&next).await, Err(ProbeError::Gap(_))));
    router.rebuild_at(next.post()).await.expect("rebuild");
    assert_projection_equals_authority(&router, &fixture, next.post()).await;
    assert_lookup(
        &router,
        &fixture,
        "after",
        &Freshness::Exact(next.post().clone()),
        Served::Projection,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_flushed_reopen_keeps_index_and_watermark_coherent() {
    let fixture = CatalogFixture::new(TENANT, "reopen")
        .await
        .expect("fixture");
    for name in ["alpha", "orders"] {
        fixture.register(name).await.expect("register");
    }
    let t0 = fixture.token().await.expect("t0");
    let store = memory_store();
    let path = "probe/reopen";
    let backend = SlateBackend::open(path, Arc::clone(&store))
        .await
        .expect("open");
    let first = router(&fixture, backend.clone());
    first.rebuild_at(&t0).await.expect("seed");
    let advance = fixture
        .rename_pinned("orders", "orders_v2")
        .await
        .expect("rename")
        .advance;
    first.apply(&advance).await.expect("apply");
    backend.flush().await.expect("flush");
    backend.close().await.expect("close");
    drop(first);

    // Restart from the same in-memory object store.
    let reopened = SlateBackend::open(path, Arc::clone(&store))
        .await
        .expect("reopen");
    let second = router(&fixture, reopened.clone());
    assert_projection_equals_authority(&second, &fixture, advance.post()).await;
    let exact = Freshness::Exact(advance.post().clone());
    assert_lookup(
        &second,
        &fixture,
        "orders_v2",
        &exact,
        Served::Projection,
        true,
    )
    .await;
    assert_lookup(
        &second,
        &fixture,
        "orders",
        &exact,
        Served::Projection,
        false,
    )
    .await;

    // The needs-rebuild mark is part of the flushed state too.
    let skipped = fixture
        .rename_pinned("alpha", "alpha_1")
        .await
        .expect("r2")
        .advance;
    let gapped = fixture
        .rename_pinned("alpha_1", "alpha_2")
        .await
        .expect("r3")
        .advance;
    assert!(matches!(
        second.apply(&gapped).await,
        Err(ProbeError::Gap(_))
    ));
    reopened.flush().await.expect("flush");
    reopened.close().await.expect("close");
    drop(second);
    let third = router(
        &fixture,
        SlateBackend::open(path, Arc::clone(&store))
            .await
            .expect("reopen 2"),
    );
    let watermark = third.projection().watermark().await.unwrap().unwrap();
    assert!(watermark.needs_rebuild);
    assert_eq!(watermark.revision, Revision::of(advance.post()));
    let closed = Served::Arco(FallbackReason::NeedsRebuild);
    assert_lookup(&third, &fixture, "orders_v2", &exact, closed, true).await;
    assert!(matches!(
        third.apply(&skipped).await,
        Err(ProbeError::NeedsRebuild)
    ));
}

// ---------------------------------------------------------------------------
// Issued advances are complete: real renames carry both names.
// ---------------------------------------------------------------------------

/// A chain and a swap through a temporary name, so every name is an old name
/// at one step and a new name at another. After each issued advance the new
/// name is a projection hit (never a silent wrong negative), the old name is
/// an authoritative negative, and every name ever used answers exactly as
/// Arco does at that revision.
async fn issued_renames_are_complete<B: KvBackend>(backend: B) {
    let label = backend.label();
    let fixture = CatalogFixture::new(TENANT, &format!("complete-{label}"))
        .await
        .expect("fixture");
    for name in ["a", "b", "c"] {
        fixture.register(name).await.expect("register");
    }
    let t0 = fixture.token().await.expect("t0");
    let router = router(&fixture, backend);
    router.rebuild_at(&t0).await.expect("seed");
    let mut every_name: BTreeSet<String> = ["a", "b", "c"].map(String::from).into();
    for (old, new) in [
        ("a", "a1"),
        ("a1", "a2"),
        ("b", "tmp"),
        ("c", "b"),
        ("tmp", "c"),
    ] {
        let rename = fixture.rename_pinned(old, new).await.expect("rename");
        assert_eq!(
            rename.advance.touched_names(),
            [old.to_string(), new.to_string()],
            "an issued rename names both index entries"
        );
        every_name.insert(new.to_string());
        assert!(matches!(
            router.apply(&rename.advance).await.expect("apply"),
            ApplyOutcome::Applied { .. }
        ));
        let post = Freshness::Exact(rename.advance.post().clone());
        let hit = assert_lookup(&router, &fixture, new, &post, Served::Projection, true).await;
        assert_eq!(hit.row.unwrap().id, rename.table.id);
        assert_lookup(&router, &fixture, old, &post, Served::Projection, false).await;
        for name in &every_name {
            let result = lookup(&router, &fixture, name, &post).await;
            assert_eq!(result.served, Served::Projection, "{name}");
            let exact = fixture
                .oracle
                .lookup_at(rename.advance.post(), &fixture.schema_id, name)
                .await
                .expect("oracle");
            assert_eq!(result.row, exact, "{name} after {old} -> {new}");
        }
        assert_projection_equals_authority(&router, &fixture, rename.advance.post()).await;
    }
    assert_eq!(router.stats().total_fallbacks(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn btreemap_issued_renames_are_complete_and_never_silently_negative() {
    issued_renames_are_complete(MapBackend::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_issued_renames_are_complete_and_never_silently_negative() {
    issued_renames_are_complete(slate_backend().await).await;
}

// ---------------------------------------------------------------------------
// Genuine pre/post issuance: no ancestry from sequence adjacency.
// ---------------------------------------------------------------------------

/// The projection holds a pre-maintenance token `stale`; maintenance then
/// republishes the same sequence under a new manifest. A caller substitutes
/// `stale` as the pre of the next (adjacent-sequence) commit.
async fn substituted_pre_is_refused<B: KvBackend>(backend: B) {
    let label = backend.label();
    let fixture = CatalogFixture::new(TENANT, &format!("substitute-{label}"))
        .await
        .expect("fixture");
    fixture.register("orders").await.expect("orders");
    let t0 = fixture.token().await.expect("t0");
    let router = router(&fixture, backend);
    router.rebuild_at(&t0).await.expect("seed");
    let mut stale = None;
    for index in 0..40 {
        let advance = fixture
            .register_pinned(&format!("m_{index:02}"))
            .await
            .expect("register");
        router.apply(&advance).await.expect("contiguous advance");
        stale = Some(advance.post().clone());
        if fixture.maintain_if_requested().await.expect("maintenance") {
            break;
        }
    }
    let stale = stale.expect("advanced");
    assert!(
        fixture.maintenance_runs() >= 1,
        "maintenance never published"
    );
    let head = fixture.token().await.expect("head");
    assert_eq!(head.logical_sequence(), stale.logical_sequence());
    assert_ne!(head.authority_manifest_id(), stale.authority_manifest_id());
    let watermark = router.projection().watermark().await.unwrap().unwrap();
    assert_eq!(watermark.revision, Revision::of(&stale));

    // The substituted pre is refused inside the serialized fixture path,
    // before anything commits.
    let refused = fixture.rename_after(&stale, "orders", "orders_v2").await;
    assert!(
        matches!(refused, Err(ProbeError::Invariant(_))),
        "{refused:?}"
    );
    assert_eq!(
        Revision::of(&fixture.token().await.unwrap()),
        Revision::of(&head),
        "a refused rename commits nothing"
    );
    let still_old = fixture
        .oracle
        .lookup_at(&head, &fixture.schema_id, "orders");
    assert!(still_old.await.unwrap().is_some());

    // Genuine issuance binds the republished head as pre: it is
    // sequence-adjacent to the watermark but not its successor.
    let advance = fixture
        .rename_after(&head, "orders", "orders_v2")
        .await
        .expect("rename")
        .advance;
    assert_eq!(Revision::of(advance.pre()), Revision::of(&head));
    assert_ne!(Revision::of(advance.pre()), watermark.revision);
    assert_eq!(
        advance.post().logical_sequence(),
        watermark.revision.logical_sequence + 1
    );

    // Apply enforces exact pre identity, so adjacency alone is a gap.
    let gap = router.apply(&advance).await;
    assert!(matches!(gap, Err(ProbeError::Gap(_))), "{gap:?}");
    let post = Freshness::Exact(advance.post().clone());
    let closed = Served::Arco(FallbackReason::NeedsRebuild);
    assert_lookup(&router, &fixture, "orders_v2", &post, closed, true).await;
    assert_lookup(&router, &fixture, "orders", &post, closed, false).await;

    // Catch-up rebuilds on the republish at the exact post token.
    let caught_up = router.catch_up(&advance).await.expect("catch up");
    assert!(
        matches!(caught_up, CatchUp::Rebuilt { .. }),
        "{caught_up:?}"
    );
    assert_projection_equals_authority(&router, &fixture, advance.post()).await;
    assert_lookup(
        &router,
        &fixture,
        "orders_v2",
        &post,
        Served::Projection,
        true,
    )
    .await;
    assert_lookup(
        &router,
        &fixture,
        "orders",
        &post,
        Served::Projection,
        false,
    )
    .await;
    assert_eq!(
        router.catch_up(&advance).await.expect("replay"),
        CatchUp::AlreadyApplied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn btreemap_substituted_pre_maintenance_token_is_refused() {
    substituted_pre_is_refused(MapBackend::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_substituted_pre_maintenance_token_is_refused() {
    substituted_pre_is_refused(slate_backend().await).await;
}

/// Post-commit notifier that does nothing (for the out-of-fixture writer).
struct NoopNotifier;

impl CatalogProjectionNotifier for NoopNotifier {
    fn notify(&self, _intent: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

/// Covers only an outside write that has already landed when the fixture
/// pins `pre`. A write racing the pin (in particular a same-sequence
/// republish before the fixture's mutation) is not detected; the probe
/// assumes a single writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outside_write_visible_at_the_pre_pin_stops_issuance() {
    let fixture = CatalogFixture::new(TENANT, "outside-writer")
        .await
        .expect("fixture");
    fixture.register("alpha").await.expect("alpha");
    let before = fixture.token().await.expect("before");
    let outside = ControlCatalogAuthority::new(fixture.storage.clone(), fixture.scope.clone())
        .expect("second authority")
        .with_projection_notifier(Arc::new(NoopNotifier));
    outside
        .register_table_in_schema(
            &fixture.catalog,
            &fixture.schema,
            RegisterTableInSchemaRequest {
                name: "outside".to_string(),
                description: None,
                location: None,
                format: Some("delta".to_string()),
                table_type: Some("EXTERNAL".to_string()),
                properties: None,
                columns: Vec::new(),
            },
            WriteOptions::default(),
        )
        .await
        .expect("outside write");
    let moved = fixture.token().await.expect("moved");
    assert_eq!(moved.logical_sequence(), before.logical_sequence() + 1);

    // `moved` is already visible when the fixture pins pre, and it is not
    // the head the fixture published, so it issues nothing after it, even
    // when the caller names the true current head.
    let pinned = fixture.rename_pinned("alpha", "alpha_1").await;
    assert!(
        matches!(pinned, Err(ProbeError::Invariant(_))),
        "{pinned:?}"
    );
    let named = fixture.rename_after(&moved, "alpha", "alpha_1").await;
    assert!(matches!(named, Err(ProbeError::Invariant(_))), "{named:?}");
    let register = fixture.register_pinned("beta").await;
    assert!(
        matches!(register, Err(ProbeError::Invariant(_))),
        "{register:?}"
    );
    assert_eq!(
        Revision::of(&fixture.token().await.unwrap()),
        Revision::of(&moved),
        "nothing committed after the outside write"
    );
}

// ---------------------------------------------------------------------------
// Projection unavailability is a counted fallback; Arco errors propagate.
// ---------------------------------------------------------------------------

/// Projection backend wrapper with injectable snapshot and read failures.
#[derive(Clone)]
struct Faulty<B> {
    inner: B,
    fail_snapshot: Arc<AtomicBool>,
    fail_reads: Arc<AtomicBool>,
}

impl<B> Faulty<B> {
    fn new(inner: B) -> Self {
        Self {
            inner,
            fail_snapshot: Arc::new(AtomicBool::new(false)),
            fail_reads: Arc::new(AtomicBool::new(false)),
        }
    }
}

struct FaultySnapshot<S> {
    inner: S,
    fail_reads: Arc<AtomicBool>,
}

fn injected(what: &str) -> ProbeError {
    ProbeError::Invariant(format!("injected projection {what} failure"))
}

#[async_trait]
impl<S: KvSnapshot> KvSnapshot for FaultySnapshot<S> {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, ProbeError> {
        if self.fail_reads.load(Ordering::SeqCst) {
            return Err(injected("read"));
        }
        self.inner.get(key).await
    }

    async fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Bytes, Bytes)>, ProbeError> {
        if self.fail_reads.load(Ordering::SeqCst) {
            return Err(injected("scan"));
        }
        self.inner.scan_prefix(prefix).await
    }
}

#[async_trait]
impl<B: KvBackend> KvBackend for Faulty<B> {
    type Snapshot = FaultySnapshot<B::Snapshot>;

    fn label(&self) -> &'static str {
        self.inner.label()
    }

    async fn snapshot(&self) -> Result<Self::Snapshot, ProbeError> {
        if self.fail_snapshot.load(Ordering::SeqCst) {
            return Err(injected("snapshot"));
        }
        Ok(FaultySnapshot {
            inner: self.inner.snapshot().await?,
            fail_reads: Arc::clone(&self.fail_reads),
        })
    }

    async fn write(&self, ops: Vec<KvOp>) -> Result<(), ProbeError> {
        self.inner.write(ops).await
    }
}

async fn unavailable_projection_falls_back<B: KvBackend + Clone>(backend: B) {
    let label = backend.label();
    let fixture = CatalogFixture::new(TENANT, &format!("unavailable-{label}"))
        .await
        .expect("fixture");
    for name in ["alpha", "orders"] {
        fixture.register(name).await.expect("register");
    }
    let t0 = fixture.token().await.expect("t0");
    let faulty = Faulty::new(backend);
    let router = router(&fixture, faulty.clone());
    router.rebuild_at(&t0).await.expect("seed");
    let advance = fixture
        .rename_pinned("orders", "orders_v2")
        .await
        .expect("rename")
        .advance;
    router.apply(&advance).await.expect("apply");
    let post = Freshness::Exact(advance.post().clone());
    let at_least_t0 = Freshness::AtLeast(t0.clone());
    let unavailable = Served::Arco(FallbackReason::ProjectionUnavailable);

    for fault in [&faulty.fail_snapshot, &faulty.fail_reads] {
        fault.store(true, Ordering::SeqCst);
        let positive =
            assert_lookup(&router, &fixture, "orders_v2", &post, unavailable, true).await;
        assert_eq!(positive.revision, Revision::of(advance.post()));
        assert_lookup(&router, &fixture, "orders", &post, unavailable, false).await;
        assert_lookup(
            &router,
            &fixture,
            "never_registered",
            &post,
            unavailable,
            false,
        )
        .await;
        // An at-least read falls back to the exact Arco read at its minimum.
        assert_lookup(&router, &fixture, "orders", &at_least_t0, unavailable, true).await;
        fault.store(false, Ordering::SeqCst);
    }
    assert_eq!(
        router
            .stats()
            .fallbacks(FallbackReason::ProjectionUnavailable),
        8
    );
    assert_eq!(router.stats().hits(), 0);

    // The projection itself was untouched and serves again.
    assert_lookup(
        &router,
        &fixture,
        "orders_v2",
        &post,
        Served::Projection,
        true,
    )
    .await;
    assert_lookup(
        &router,
        &fixture,
        "orders",
        &post,
        Served::Projection,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn btreemap_unavailable_projection_falls_back_to_exact_arco() {
    unavailable_projection_falls_back(MapBackend::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slatedb_unavailable_projection_falls_back_to_exact_arco() {
    unavailable_projection_falls_back(slate_backend().await).await;
}

/// Arco storage wrapper that can fail every read.
#[derive(Default)]
struct FlakyStorage {
    inner: MemoryBackend,
    fail_reads: AtomicBool,
}

impl FlakyStorage {
    fn check(&self, path: &str) -> arco_core::Result<()> {
        if self.fail_reads.load(Ordering::SeqCst) {
            Err(arco_core::Error::storage(format!(
                "injected authority read failure at {path}"
            )))
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl StorageBackend for FlakyStorage {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.check(path)?;
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.check(path)?;
        self.inner.get_range(path, range).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> arco_core::Result<ClassifiedBytes> {
        self.check(path)?;
        self.inner.get_range_with_ownership(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.check(prefix)?;
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.check(prefix)?;
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.check(path)?;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arco_failures_propagate_through_every_fallback() {
    let storage = Arc::new(FlakyStorage::default());
    let fixture = CatalogFixture::new_on(storage.clone(), TENANT, "arco-errors")
        .await
        .expect("fixture");
    fixture.register("orders").await.expect("orders");
    let t0 = fixture.token().await.expect("t0");
    let faulty = Faulty::new(MapBackend::new());
    router(&fixture, faulty.clone())
        .rebuild_at(&t0)
        .await
        .expect("seed");
    let advance = fixture
        .rename_pinned("orders", "orders_v2")
        .await
        .expect("rename")
        .advance;
    let post = Freshness::Exact(advance.post().clone());
    let schema = fixture.schema_id.clone();

    // Same projection (frozen at t0), oracle with a cold read cache so its
    // fallback reads reach the failing storage.
    let cold = ReadRouter::new(
        HotCellProjection::new(faulty.clone(), &fixture.scope, &schema),
        fixture.fresh_oracle().expect("fresh oracle"),
    );
    storage.fail_reads.store(true, Ordering::SeqCst);

    // Projection unavailable and Arco failing: the Arco error is returned,
    // never an empty answer.
    faulty.fail_snapshot.store(true, Ordering::SeqCst);
    let unavailable = cold.lookup(&schema, "orders_v2", &post).await;
    assert!(
        matches!(unavailable, Err(ProbeError::Arco(_))),
        "{unavailable:?}"
    );
    let negative = cold.lookup(&schema, "orders", &post).await;
    assert!(matches!(negative, Err(ProbeError::Arco(_))), "{negative:?}");
    assert_eq!(
        cold.stats()
            .fallbacks(FallbackReason::ProjectionUnavailable),
        2
    );
    faulty.fail_snapshot.store(false, Ordering::SeqCst);

    // Projection healthy but behind: the fallback's Arco error is returned.
    let behind = cold.lookup(&schema, "orders_v2", &post).await;
    assert!(matches!(behind, Err(ProbeError::Arco(_))), "{behind:?}");
    assert_eq!(cold.stats().fallbacks(FallbackReason::WatermarkBehind), 1);

    // Storage restored: the same router answers from Arco, both ways.
    storage.fail_reads.store(false, Ordering::SeqCst);
    let found = cold
        .lookup(&schema, "orders_v2", &post)
        .await
        .expect("found");
    assert_eq!(found.served, Served::Arco(FallbackReason::WatermarkBehind));
    assert!(found.row.is_some());
    let gone = cold.lookup(&schema, "orders", &post).await.expect("gone");
    assert_eq!(gone.row, None);
    assert_eq!(cold.stats().hits(), 0);
}

// ---------------------------------------------------------------------------
// Opt-in matched benchmark.
// ---------------------------------------------------------------------------

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[derive(Default)]
struct Samples(Vec<Duration>);

impl Samples {
    fn push(&mut self, elapsed: Duration) {
        self.0.push(elapsed);
    }

    fn summary(&self) -> serde_json::Value {
        let mut sorted = self.0.clone();
        sorted.sort();
        let count = sorted.len();
        let pick = |quantile: f64| -> f64 {
            if count == 0 {
                return 0.0;
            }
            #[allow(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                clippy::cast_precision_loss,
                reason = "nearest-rank index over a bounded sample count"
            )]
            let rank = ((quantile * count as f64).ceil() as usize).clamp(1, count);
            micros(sorted[rank - 1])
        };
        #[allow(clippy::cast_precision_loss, reason = "report-only mean")]
        let mean = if count == 0 {
            0.0
        } else {
            sorted.iter().map(|value| micros(*value)).sum::<f64>() / count as f64
        };
        serde_json::json!({
            "samples": count,
            "p50_us": pick(0.50),
            "p95_us": pick(0.95),
            "p99_us": pick(0.99),
            "mean_us": round(mean),
            "max_us": sorted.last().map_or(0.0, |value| micros(*value)),
        })
    }
}

fn micros(duration: Duration) -> f64 {
    round(duration.as_secs_f64() * 1e6)
}

fn round(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

#[derive(Clone, Copy, Debug)]
enum Class {
    RenamedNew,
    RenamedOld,
    Unrenamed,
    Absent,
}

fn lookup_mix(
    samples: usize,
    renamed: &[(String, String)],
    unrenamed: &[String],
) -> Vec<(Class, String)> {
    (0..samples)
        .map(|index| match index % 10 {
            0..=3 => (Class::RenamedNew, renamed[index % renamed.len()].1.clone()),
            4..=7 => (Class::RenamedOld, renamed[index % renamed.len()].0.clone()),
            8 => (
                Class::Unrenamed,
                unrenamed[(index * 7919) % unrenamed.len()].clone(),
            ),
            _ => (Class::Absent, format!("absent_{index:06}")),
        })
        .collect()
}

async fn measure_router<B: KvBackend>(
    router: &ReadRouter<B>,
    schema_id: &str,
    mix: &[(Class, String)],
    warmup: usize,
    freshness: &Freshness,
    expected: &[Option<TableRow>],
) -> Samples {
    for (_, name) in mix.iter().take(warmup) {
        router
            .lookup(schema_id, name, freshness)
            .await
            .expect("warmup");
    }
    router.stats().reset();
    let mut samples = Samples::default();
    for ((_, name), want) in mix.iter().zip(expected) {
        let started = Instant::now();
        let result = router
            .lookup(schema_id, name, freshness)
            .await
            .expect("lookup");
        samples.push(started.elapsed());
        assert_eq!(
            &result.row,
            want,
            "{} {name}",
            router.projection().backend().label()
        );
    }
    samples
}

fn router_counts<B: KvBackend>(router: &ReadRouter<B>) -> serde_json::Value {
    serde_json::json!({
        "projection_hits": router.stats().hits(),
        "fallbacks": router.stats().fallback_counts(),
    })
}

/// Opt-in matched benchmark. Run with:
/// `cargo shared test --locked --release --manifest-path experiments/moraine-slatedb-probe/Cargo.toml --test rename_read -- --ignored --nocapture --test-threads=1`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in benchmark; run with --release -- --ignored --nocapture"]
async fn benchmark_report() {
    let tables = env_usize("PROBE_TABLES", 1024).max(32);
    // At most 16 renames after seeding keeps the L0 suffix under the
    // authority's 32-segment write backpressure without maintenance.
    let renames = env_usize("PROBE_RENAMES", 16).clamp(1, 16);
    let samples = env_usize("PROBE_SAMPLES", 2000).max(100);
    let warmup = env_usize("PROBE_WARMUP", 200);

    let fixture = CatalogFixture::new("bench-tenant", "bench-workspace")
        .await
        .expect("fixture");
    let schema = fixture.schema_id.clone();
    let names: Vec<String> = (0..tables).map(|index| format!("t_{index:05}")).collect();
    let seed_started = Instant::now();
    fixture.seed_tables(&names).await.expect("seed");
    let seed_elapsed = seed_started.elapsed();
    let seed_maintenance_runs = fixture.maintenance_runs();
    let t0 = fixture.token().await.expect("t0");

    // Cold paths at t0: a fresh store handle (cold per-handle read cache)
    // for Arco; empty backend + atomic rebuild + first read for projections.
    let probe_name = names[tables / 2].clone();
    let cold_oracle = fixture.fresh_oracle().expect("fresh oracle");
    let started = Instant::now();
    cold_oracle
        .lookup_at(&t0, &schema, &probe_name)
        .await
        .expect("cold arco");
    let arco_first_read = started.elapsed();

    let map = router(&fixture, MapBackend::new());
    let started = Instant::now();
    let map_seed = map.rebuild_at(&t0).await.expect("map seed");
    let map_rebuild_t0 = started.elapsed();
    let started = Instant::now();
    map.lookup(&schema, &probe_name, &Freshness::Exact(t0.clone()))
        .await
        .expect("map first");
    let map_first_read = started.elapsed();

    let slate_store = memory_store();
    let slate_path = "bench/hot-cell";
    let started = Instant::now();
    let slate_backend = SlateBackend::open(slate_path, Arc::clone(&slate_store))
        .await
        .expect("open");
    let slate_open = started.elapsed();
    let slate = router(&fixture, slate_backend.clone());
    let started = Instant::now();
    let slate_seed = slate.rebuild_at(&t0).await.expect("slate seed");
    let slate_rebuild_t0 = started.elapsed();
    let started = Instant::now();
    slate
        .lookup(&schema, &probe_name, &Freshness::Exact(t0.clone()))
        .await
        .expect("slate first");
    let slate_first_read = started.elapsed();
    assert_eq!(map_seed.tables, tables);
    assert_eq!(slate_seed.tables, tables);

    // Renames with pinned tokens; projections stay frozen at t0.
    let stride = tables / renames;
    let mut renamed = Vec::with_capacity(renames);
    let mut advances = Vec::with_capacity(renames);
    for index in 0..renames {
        let old = names[index * stride].clone();
        let new = format!("{old}_renamed");
        let rename = fixture.rename_pinned(&old, &new).await.expect("rename");
        advances.push(rename.advance);
        renamed.push((old, new));
    }
    let t_r = advances.last().expect("advance").post().clone();
    let unrenamed: Vec<String> = names
        .iter()
        .filter(|name| !renamed.iter().any(|(old, _)| old == *name))
        .cloned()
        .collect();
    let mix = lookup_mix(samples, &renamed, &unrenamed);
    let at_t_r = Freshness::Exact(t_r.clone());

    // Expected answers from one pinned exact reader at t_r.
    let pinned = fixture.oracle.reader_at(&t_r).await.expect("pinned");
    let mut expected = Vec::with_capacity(mix.len());
    for (class, name) in &mix {
        let row = lookup_with(pinned.as_ref(), &schema, name)
            .await
            .expect("expected");
        match class {
            Class::RenamedNew | Class::Unrenamed => assert!(row.is_some(), "{name}"),
            Class::RenamedOld | Class::Absent => assert!(row.is_none(), "{name}"),
        }
        expected.push(row);
    }

    // Direct Arco: a retained reader opened per lookup, and one reused reader.
    let mut arco_read_at = Samples::default();
    for (_, name) in mix.iter().take(warmup) {
        fixture
            .oracle
            .lookup_at(&t_r, &schema, name)
            .await
            .expect("warmup");
    }
    for ((_, name), want) in mix.iter().zip(&expected) {
        let started = Instant::now();
        let row = fixture
            .oracle
            .lookup_at(&t_r, &schema, name)
            .await
            .expect("arco");
        arco_read_at.push(started.elapsed());
        assert_eq!(&row, want);
    }
    let mut arco_reused = Samples::default();
    for ((_, name), want) in mix.iter().zip(&expected) {
        let started = Instant::now();
        let row = lookup_with(pinned.as_ref(), &schema, name)
            .await
            .expect("arco reused");
        arco_reused.push(started.elapsed());
        assert_eq!(&row, want);
    }

    // Frozen projections asked for t_r: every lookup falls back.
    let map_frozen = measure_router(&map, &schema, &mix, warmup, &at_t_r, &expected).await;
    let map_frozen_counts = router_counts(&map);
    let slate_frozen = measure_router(&slate, &schema, &mix, warmup, &at_t_r, &expected).await;
    let slate_frozen_counts = router_counts(&slate);
    assert_eq!(map.stats().hits() + slate.stats().hits(), 0);

    // Catch-up: apply every pinned advance, one atomic batch each.
    let mut map_catch_up = Samples::default();
    let mut slate_catch_up = Samples::default();
    for advance in &advances {
        let started = Instant::now();
        map.apply(advance).await.expect("map apply");
        map_catch_up.push(started.elapsed());
        let started = Instant::now();
        slate.apply(advance).await.expect("slate apply");
        slate_catch_up.push(started.elapsed());
    }
    assert_projection_equals_authority(&map, &fixture, &t_r).await;
    assert_projection_equals_authority(&slate, &fixture, &t_r).await;

    // Warm hits at t_r on the same mix.
    let map_warm = measure_router(&map, &schema, &mix, warmup, &at_t_r, &expected).await;
    let map_warm_counts = router_counts(&map);
    let slate_warm = measure_router(&slate, &schema, &mix, warmup, &at_t_r, &expected).await;
    let slate_warm_counts = router_counts(&slate);
    assert_eq!(
        map.stats().total_fallbacks() + slate.stats().total_fallbacks(),
        0
    );

    // Old exact revision falls back; at-least old is served by the newer snapshot.
    let old_mix: Vec<(Class, String)> = mix.iter().take(samples / 4).cloned().collect();
    let mut old_expected = Vec::with_capacity(old_mix.len());
    let t0_reader = fixture.oracle.reader_at(&t0).await.expect("t0 reader");
    for (_, name) in &old_mix {
        old_expected.push(
            lookup_with(t0_reader.as_ref(), &schema, name)
                .await
                .expect("t0"),
        );
    }
    let slate_old_exact = measure_router(
        &slate,
        &schema,
        &old_mix,
        0,
        &Freshness::Exact(t0.clone()),
        &old_expected,
    )
    .await;
    let slate_old_exact_counts = router_counts(&slate);
    let slate_at_least_old = measure_router(
        &slate,
        &schema,
        &old_mix,
        0,
        &Freshness::AtLeast(t0.clone()),
        &expected[..old_mix.len()],
    )
    .await;
    let slate_at_least_old_counts = router_counts(&slate);

    // Build at t_r into fresh, empty backends: the cost of replacing catch-up
    // with a full rebuild (it does not include deleting an old projection).
    let started = Instant::now();
    router(&fixture, MapBackend::new())
        .rebuild_at(&t_r)
        .await
        .expect("map rebuild");
    let map_rebuild_t_r = started.elapsed();
    let fresh_slate = SlateBackend::open("bench/rebuild", memory_store())
        .await
        .expect("open");
    let started = Instant::now();
    router(&fixture, fresh_slate.clone())
        .rebuild_at(&t_r)
        .await
        .expect("slate rebuild");
    let slate_rebuild_t_r = started.elapsed();
    fresh_slate.close().await.expect("close");

    // Flushed restart from the same in-memory object store.
    let started = Instant::now();
    slate_backend.flush().await.expect("flush");
    let slate_flush = started.elapsed();
    let started = Instant::now();
    slate_backend.close().await.expect("close");
    let slate_close = started.elapsed();
    drop(slate);
    let started = Instant::now();
    let reopened_backend = SlateBackend::open(slate_path, Arc::clone(&slate_store))
        .await
        .expect("reopen");
    let slate_reopen = started.elapsed();
    let reopened = router(&fixture, reopened_backend.clone());
    let started = Instant::now();
    let first = reopened
        .lookup(&schema, &mix[0].1, &at_t_r)
        .await
        .expect("first after reopen");
    let slate_reopen_first_read = started.elapsed();
    assert_eq!(first.served, Served::Projection);
    assert_projection_equals_authority(&reopened, &fixture, &t_r).await;
    let slate_reopened_warm =
        measure_router(&reopened, &schema, &mix, warmup, &at_t_r, &expected).await;
    let slate_reopened_counts = router_counts(&reopened);
    reopened_backend.close().await.expect("close");

    let row_bytes: usize = fixture
        .oracle
        .scan_tables_at(&t_r, &schema)
        .await
        .expect("scan")
        .iter()
        .map(|entry| entry.row.bytes.len())
        .sum();
    let report = serde_json::json!({
        "probe": "moraine-slatedb-read-probe",
        "profile": if cfg!(debug_assertions) { "debug (unoptimized)" } else { "release" },
        "data": {
            "tables": tables,
            "renames": renames,
            "lookup_samples_per_path": samples,
            "warmup_lookups_per_path": warmup,
            "lookup_mix": "40% renamed-new (hit), 40% renamed-old (negative), 10% unrenamed (hit), 10% never-registered (negative)",
            "total_table_row_bytes": row_bytes,
            "seed_commits": tables + 2,
            "seed_maintenance_publications": seed_maintenance_runs,
            "l0_commits_since_last_maintenance_at_t_r": fixture.commits_since_maintenance(),
            "t0_logical_sequence": t0.logical_sequence(),
            "t_r_logical_sequence": t_r.logical_sequence(),
            "seed_wall_ms": round(seed_elapsed.as_secs_f64() * 1e3),
        },
        "backends": {
            "arco": "ControlCatalogAuthority + ControlMvpStateStore (format 9) on arco_core::MemoryBackend; default per-handle read cache (32 MiB metadata, 128 MiB decoded); no-op projection notifier",
            "btreemap": "std BTreeMap behind tokio RwLock (snapshot = read guard)",
            "slatedb": "slatedb 0.16.0, default-features = false, Settings::default() (WAL on, flush_interval 100 ms, l0_sst_size_bytes 64 MiB, compactor and GC on, no compression); no block or meta cache (foyer/moka features off); object-store disk cache off; object_store InMemory; reads DurabilityLevel::Memory via one DbSnapshot per lookup",
        },
        "cold": {
            "arco_first_read_fresh_handle_us": micros(arco_first_read),
            "btreemap_fresh_backend_build_at_t0_ms": round(map_rebuild_t0.as_secs_f64() * 1e3),
            "btreemap_first_read_us": micros(map_first_read),
            "slatedb_open_us": micros(slate_open),
            "slatedb_fresh_backend_build_at_t0_ms": round(slate_rebuild_t0.as_secs_f64() * 1e3),
            "slatedb_first_read_us": micros(slate_first_read),
            "fresh_build_batch_ops": slate_seed.ops,
        },
        "warm_exact_at_t_r": {
            "arco_read_at_per_lookup": arco_read_at.summary(),
            "arco_pinned_reader_reused": arco_reused.summary(),
            "btreemap_router": map_warm.summary(),
            "btreemap_router_counts": map_warm_counts,
            "slatedb_router": slate_warm.summary(),
            "slatedb_router_counts": slate_warm_counts,
        },
        "frozen_projection_exact_at_t_r": {
            "btreemap_router": map_frozen.summary(),
            "btreemap_router_counts": map_frozen_counts,
            "slatedb_router": slate_frozen.summary(),
            "slatedb_router_counts": slate_frozen_counts,
        },
        "catch_up": {
            "advances": renames,
            "btreemap_apply": map_catch_up.summary(),
            "slatedb_apply": slate_catch_up.summary(),
            "btreemap_fresh_backend_build_at_t_r_ms": round(map_rebuild_t_r.as_secs_f64() * 1e3),
            "slatedb_fresh_backend_build_at_t_r_ms": round(slate_rebuild_t_r.as_secs_f64() * 1e3),
        },
        "old_revision_on_caught_up_slatedb": {
            "exact_t0": slate_old_exact.summary(),
            "exact_t0_counts": slate_old_exact_counts,
            "at_least_t0": slate_at_least_old.summary(),
            "at_least_t0_counts": slate_at_least_old_counts,
        },
        "slatedb_flushed_restart_same_memory_store": {
            "flush_us": micros(slate_flush),
            "close_us": micros(slate_close),
            "reopen_us": micros(slate_reopen),
            "first_read_after_reopen_us": micros(slate_reopen_first_read),
            "warm_after_reopen": slate_reopened_warm.summary(),
            "warm_after_reopen_counts": slate_reopened_counts,
        },
        "claims": "In-process, in-memory object stores only. No live object-store, network, or Turntable performance claim. No crash-recovery or durable multi-revision history claim.",
    });
    println!(
        "PROBE_REPORT_JSON {}",
        serde_json::to_string(&report).expect("json")
    );
    println!("{}", serde_json::to_string_pretty(&report).expect("json"));
}
