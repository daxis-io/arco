use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_core::{CatalogPaths, WritePrecondition};

use super::*;
use crate::authz::compiler::{
    PermissionCompileInput, SecurableObject, TypedIndexInput, compile_permissions,
    compile_typed_index,
};
use crate::authz::decision::IdentityBinding;
use crate::authz::enforce::PermissionView;
use crate::authz::formats::{MarkerAttestation, publish_format_marker};
use crate::catalog_authority::schema_point_txn::schema_fixture_rows;
use crate::identity::memberships::IdentitySnapshot;
use crate::metastore::events::{GrantRecord, LifecycleState, PrincipalKind, PrincipalRecord};
use crate::metastore::replay::MetastoreState;
use crate::state_store::indexed_capture::test_support::Backend;
use crate::storage_allocation::{ALLOCATION_RECORD, CatalogStorageProvisioner, IDENTITY_CLAIM};

mod commit_sizes;
mod s3;

const ALLOCATION: Allocation = Allocation::new(OPERATION, arco_indexed_state::FIRST_INCARNATION);
const OPERATION: Uuid = Uuid::from_u128(0x018f0000_0000_7000_8000_000000000002);

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::new("tenant", "request", "indexed-catalog").unwrap()
}

fn binding() -> IdentityBinding {
    IdentityBinding::new("https://issuer.example", "sub")
}

fn options(principal: &str, idempotency_key: &str) -> WriteOptions {
    WriteOptions::with_idempotency(idempotency_key).with_caller(CatalogCaller::new(
        principal,
        scope(),
        Some(binding()),
    ))
}

fn authorizer(allowed: bool) -> CatalogAuthorizer {
    let watermark = if allowed { "granted" } else { "revoked" };
    let mut metastore = MetastoreState::empty();
    for principal in ["alice", "bob"] {
        metastore.principals.insert(
            principal.into(),
            PrincipalRecord {
                principal_id: principal.into(),
                name: principal.into(),
                principal_kind: PrincipalKind::User,
                owner: principal.into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            },
        );
        for privilege in ["USE_CATALOG", "CREATE_SCHEMA"] {
            let grant_id = format!("{principal}-{privilege}");
            metastore.grants.insert(
                grant_id.clone(),
                GrantRecord {
                    grant_id,
                    object_id: "parent-id".into(),
                    object_type: "CATALOG".into(),
                    principal_id: principal.into(),
                    privilege: privilege.into(),
                    owner: "owner".into(),
                    lifecycle_state: if allowed {
                        LifecycleState::Active
                    } else {
                        LifecycleState::Disabled
                    },
                    updated_at_ms: 1,
                    properties: BTreeMap::new(),
                    identity_cut: None,
                },
            );
        }
    }
    let legacy = compile_permissions(PermissionCompileInput {
        metastore: &metastore,
        identity: &IdentitySnapshot::new(watermark, Vec::new()),
        securables: &[
            SecurableObject::new("indexed-catalog", "METASTORE", None, "owner"),
            SecurableObject::new("parent-id", "CATALOG", Some("indexed-catalog"), "owner"),
        ],
        ledger_watermark: watermark,
    })
    .unwrap();
    let typed = compile_typed_index(
        TypedIndexInput::new(&metastore, watermark).with_identity_binding(&|_| Some(binding())),
    );
    CatalogAuthorizer::new(
        PermissionView::new(scope(), Arc::new(legacy), Arc::new(typed)).unwrap(),
        DecisionMode::Enforce,
        false,
    )
}

fn permitted() -> impl Fn(ControlPlaneScope) -> std::future::Ready<Result<CatalogAuthorizer>> {
    |request| {
        assert_eq!(request, scope());
        std::future::ready(Ok(authorizer(true)))
    }
}

async fn activate(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "test".into(),
            drain_attestation: "isolated indexed fixture".into(),
            attested_at_ms: Utc::now().timestamp_millis(),
        },
    )
    .unwrap();
    publish_format_marker(storage, &marker).await.unwrap();
}

async fn assert_commit_records(storage: ScopedStorage, created: &IndexedSchemaCommit) {
    let fresh = Authority::new(storage, ALLOCATION);
    let schema_key = key(&super::super::object_key(
        super::super::SCHEMA_KIND,
        &created.schema.id,
    ));
    let source = &created.revision;
    assert!(fresh.get_at(source, &schema_key).await.unwrap().0.is_some());
    let outbox = fresh
        .scan_at(source, "outbox/", "outbox0", 2)
        .await
        .unwrap();
    assert_eq!(outbox.entries.len(), 1);
    let (_, bytes) = outbox.entries.first().unwrap();
    let intent: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        intent
            .get("contractVersion")
            .and_then(serde_json::Value::as_u64),
        Some(u64::from(ProjectionIntentV1::CONTRACT_VERSION))
    );
    assert_eq!(
        intent
            .get("projectionKind")
            .and_then(serde_json::Value::as_str),
        Some(CATALOG_PARQUET_PROJECTION_CONSUMER_ID)
    );
    assert_eq!(
        intent
            .get("sourceLogicalSequence")
            .and_then(serde_json::Value::as_u64),
        Some(source.revision())
    );
    assert_eq!(
        intent
            .get("sourceAuthorityManifestId")
            .and_then(serde_json::Value::as_str),
        Some(source.logical_id())
    );
    assert_eq!(
        intent
            .pointer("/payload/decisionAudit/fields/principal")
            .and_then(serde_json::Value::as_str),
        Some("alice")
    );
}

async fn activate_and_seed_parent(storage: &ScopedStorage) {
    activate(storage).await;
    let setup = Authority::new(storage.clone(), ALLOCATION);
    let mut txn = setup.begin_points().await.unwrap();
    for (key, bytes) in schema_fixture_rows(0).unwrap() {
        txn.point_put(&key, bytes).await.unwrap();
    }
    txn.publish().await.unwrap();
}

struct AllocatedCommand {
    registry: Arc<Backend>,
    catalog: Arc<Backend>,
    storage: ScopedStorage,
    writer: IndexedSchemaWriter,
}

async fn allocated_command() -> AllocatedCommand {
    allocated_rows(None).await
}

async fn allocated_rows(pack_schemas: Option<usize>) -> AllocatedCommand {
    let registry = Arc::new(Backend::default());
    let catalog = Arc::new(Backend::default());
    let owner = CatalogStorageProvisioner::new_indexed_metastore(
        registry.clone(),
        catalog.clone(),
        &scope(),
        "s3://catalog",
        OPERATION,
    )
    .unwrap();
    owner.provision().await.unwrap();
    let storage = ScopedStorage::new_metastore_scoped(catalog.clone(), &scope()).unwrap();
    if let Some(count) = pack_schemas {
        // Replace only the empty bootstrap of this isolated fixture before opening it.
        storage.delete(arco_indexed_state::HEAD).await.unwrap();
        activate(&storage).await;
        let authority = Authority::new(storage.clone(), ALLOCATION);
        initialize_rows(&authority, count).await;
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("fixture", b"packed".to_vec()).await.unwrap();
        txn.publish().await.unwrap();
        authority.pack().await.unwrap();
    } else {
        activate_and_seed_parent(&storage).await;
    }
    let writer = owner.open_indexed_schema_writer().await.unwrap();
    AllocatedCommand {
        registry,
        catalog,
        storage,
        writer,
    }
}

#[tokio::test]
async fn allocated_command_recovers_original_ack_and_reauthorizes_replay() {
    let AllocatedCommand {
        registry,
        catalog: backend,
        storage,
        writer,
    } = allocated_command().await;
    let writer = Arc::new(writer);
    let task = Arc::clone(&writer);
    let (selected, release) = backend.arm("/indexed/head", true);
    backend.counts.reset();
    let mut active = tokio::spawn(async move {
        task.create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            permitted(),
        )
        .await
    });
    tokio::select! {
        reached = tokio::time::timeout(Duration::from_secs(5), selected) => {
            reached.unwrap().unwrap();
        }
        finished = &mut active => {
            panic!("schema command completed before its HEAD publication: {:?}", finished.unwrap().err());
        }
    }
    release.send(()).unwrap();
    let created = active.await.unwrap().unwrap();
    assert_eq!(created.work.put_attempts, 1);
    assert_eq!(backend.counts.snapshot()[4], 1);
    assert_eq!(created.schema.owner_principal_id.as_deref(), Some("alice"));
    assert!(created.revision.committed_at_ms() > 0);

    assert_commit_records(storage, &created).await;

    let retry = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            permitted(),
        )
        .await
        .unwrap();
    assert_eq!(retry.schema.id, created.schema.id);
    assert_eq!(retry.schema.description, created.schema.description);
    assert_eq!(retry.schema.created_at, created.schema.created_at);
    assert_eq!(retry.revision, created.revision);
    assert_eq!(retry.work.put_attempts, 0);
    let changed = writer
        .create_schema(
            "parent",
            "sales",
            Some("different"),
            options("alice", "sale"),
            permitted(),
        )
        .await;
    assert!(changed.is_err());
    let different_caller = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("bob", "sale"),
            permitted(),
        )
        .await;
    assert!(different_caller.is_err());
    let revoked = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            |_| async { Ok(authorizer(false)) },
        )
        .await;
    assert!(matches!(
        revoked,
        Err(CatalogError::RequestFailed {
            http_status: 403,
            ..
        })
    ));
    assert_eq!(backend.counts.snapshot()[4], 1);
    measure_checked_command(&writer, &registry, &backend).await;
}

fn backend_counts(counts: [u64; 7]) -> serde_json::Value {
    let [
        bounded_get,
        range_get,
        get,
        head,
        put,
        bytes_read,
        bytes_written,
    ] = counts;
    serde_json::json!({
        "bounded_get": bounded_get, "range_get": range_get, "get": get, "head": head,
        "put": put, "bytes_read": bytes_read, "bytes_written": bytes_written,
    })
}

fn save_report(name: &str, sample: &serde_json::Value) {
    if let Some(dir) = std::env::var_os("ARCO_INDEXED_SCHEMA_REPORT_DIR") {
        std::fs::write(
            std::path::Path::new(&dir).join(name),
            serde_json::to_vec_pretty(sample).unwrap(),
        )
        .unwrap();
    }
}

async fn measure_checked_command(
    writer: &IndexedSchemaWriter,
    registry: &Backend,
    catalog: &Backend,
) {
    registry.counts.reset();
    catalog.counts.reset();
    let started = Instant::now();
    let result = writer
        .create_schema(
            "parent",
            "inventory",
            None,
            options("alice", "inventory"),
            permitted(),
        )
        .await
        .unwrap();
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(result.work.head_reads, 1);
    assert_eq!(result.work.put_attempts, 1);
    let registry_calls = registry.counts.snapshot();
    let catalog_calls = catalog.counts.snapshot();
    assert!(
        matches!(registry_calls, [2, 0, 0, 0, 0, _, _]),
        "{registry_calls:?}"
    );
    assert!(
        matches!(catalog_calls, [3, 0, 0, 6, 1, _, _]),
        "{catalog_calls:?}"
    );
    save_report(
        "indexed-schema-checked-command.json",
        &serde_json::json!({
            "backend": "memory",
            "workload": "one schema create with a reused checked allocation",
            "elapsed_ms": elapsed_ms,
            "engine_work": result.work,
            "registry_backend_calls": backend_counts(registry_calls),
            "catalog_backend_calls": backend_counts(catalog_calls),
        }),
    );
}

#[tokio::test]
async fn inline_head_cas_rechecks_allocation_and_layout_before_publishing() {
    let control_head =
        crate::state_store::control_mvp::ControlMvpPaths::new("catalog").current_pointer();
    for key in [
        ALLOCATION_RECORD,
        IDENTITY_CLAIM,
        CatalogPaths::ROOT_MANIFEST,
        CatalogPaths::BOOTSTRAP,
        &control_head,
    ] {
        let fixture = allocated_command().await;
        let tamper = if key == ALLOCATION_RECORD {
            ScopedStorage::new_metastore_scoped(fixture.registry.clone(), &scope()).unwrap()
        } else {
            fixture.storage.clone()
        };
        fixture.registry.counts.reset();
        fixture.catalog.counts.reset();
        let result = fixture
            .writer
            .create_schema(
                "parent",
                "blocked",
                None,
                options("alice", "blocked"),
                |_| {
                    let tamper = tamper.clone();
                    async move {
                        tamper
                            .put_raw(key, Bytes::from_static(b"changed"), WritePrecondition::None)
                            .await?;
                        Ok(authorizer(true))
                    }
                },
            )
            .await;
        assert!(result.is_err(), "published after {key} changed");
        assert_eq!(
            fixture.registry.counts.snapshot()[4],
            u64::from(key == ALLOCATION_RECORD)
        );
        assert_eq!(
            fixture.catalog.counts.snapshot()[4],
            u64::from(key != ALLOCATION_RECORD)
        );
    }
}

#[tokio::test]
async fn packed_root_must_still_exist_before_publication() {
    let fixture = allocated_command().await;
    Authority::new(fixture.storage.clone(), ALLOCATION)
        .pack()
        .await
        .unwrap();
    let packs = fixture.storage.list("indexed/packs").await.unwrap();
    assert_eq!(packs.len(), 1);
    let pack = packs.first().unwrap();
    fixture.catalog.counts.reset();
    let result = fixture
        .writer
        .create_schema(
            "parent",
            "blocked",
            None,
            options("alice", "blocked"),
            |_| {
                let storage = fixture.storage.clone();
                async move {
                    storage.delete(pack.as_str()).await?;
                    Ok(authorizer(true))
                }
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
    assert!(
        fixture
            .storage
            .head_raw(pack.as_str())
            .await
            .unwrap()
            .is_none()
    );
}

async fn seeded_writer(count: usize) -> (Arc<Backend>, IndexedSchemaWriter) {
    let backend = Arc::new(Backend::default());
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope()).unwrap();
    activate(&storage).await;
    initialize_rows(&Authority::new(storage.clone(), ALLOCATION), count).await;
    (
        backend,
        IndexedSchemaWriter::new(storage, None, ALLOCATION).unwrap(),
    )
}

async fn initialize_rows(authority: &Authority, count: usize) {
    authority
        .initialize_rows_fixture(
            schema_fixture_rows(count)
                .unwrap()
                .into_iter()
                .map(|(raw, bytes)| (key(&raw), bytes.to_vec()))
                .collect(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn cold_packed_command_checks_allocation_at_pin_and_publication() {
    let mut samples = Vec::new();
    let mut pinned_guards = None;
    for schemas in [100, 100_000] {
        let mut guards = [0; 2];
        for (index, use_pinned_ranges) in [false, true].into_iter().enumerate() {
            let mut fixture = allocated_rows(Some(schemas)).await;
            if !use_pinned_ranges {
                fixture.writer.immutable_reads = None;
            }
            fixture.catalog.counts.reset();
            fixture.registry.counts.reset();
            let started = Instant::now();
            let created = fixture
                .writer
                .create_schema("parent", "new", None, options("alice", "cold"), permitted())
                .await
                .unwrap();
            let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
            let registry = fixture.registry.counts.snapshot();
            let data = fixture.catalog.counts.snapshot();
            assert_eq!(created.work.head_reads, 1);
            assert_eq!(created.work.put_attempts, 1);
            assert_eq!(data[4], 1);
            assert!(created.work.range_reads > 0);
            assert!(created.work.range_reads <= 19);
            assert!(created.work.rows_examined < 400);
            assert_commit_records(fixture.storage, &created).await;
            let retry = fixture
                .writer
                .create_schema("parent", "new", None, options("alice", "cold"), permitted())
                .await
                .unwrap();
            assert_eq!(retry.revision, created.revision);
            assert_eq!(retry.work.put_attempts, 0);
            guards[index] = registry[0];
            samples.push(serde_json::json!({
                "unrelated_schemas": schemas,
                "pinned_immutable_ranges": use_pinned_ranges,
                "elapsed_ms": elapsed_ms,
                "engine_work": created.work,
                "registry_backend_calls": backend_counts(registry),
                "catalog_backend_calls": backend_counts(data),
            }));
        }
        assert!(guards[0] >= guards[1] + 2, "{guards:?}");
        assert_eq!(*pinned_guards.get_or_insert(guards[1]), guards[1]);
    }
    save_report(
        "indexed-schema-cold-packed.json",
        &serde_json::json!({
            "backend": "memory",
            "workload": "first create after packing with a fresh checked writer and marker cache",
            "samples": samples,
        }),
    );
}

#[tokio::test]
async fn packed_receipt_replay_rechecks_the_registry_before_returning() {
    let fixture = allocated_command().await;
    let original = fixture
        .writer
        .create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            permitted(),
        )
        .await
        .unwrap();
    Authority::new(fixture.storage.clone(), ALLOCATION)
        .pack()
        .await
        .unwrap();
    let fresh = IndexedSchemaWriter::new(
        fixture.writer.storage.clone(),
        fixture.writer.immutable_reads.clone(),
        ALLOCATION,
    )
    .unwrap();
    let replay = fresh
        .create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            permitted(),
        )
        .await
        .unwrap();
    assert_eq!(replay.revision, original.revision);
    assert_eq!(replay.work.put_attempts, 0);
    let registry = ScopedStorage::new_metastore_scoped(fixture.registry, &scope()).unwrap();
    fixture.catalog.counts.reset();
    let result = fixture
        .writer
        .create_schema("parent", "sales", None, options("alice", "sales"), |_| {
            let registry = registry.clone();
            async move {
                registry
                    .put_raw(
                        ALLOCATION_RECORD,
                        Bytes::from_static(b"changed"),
                        WritePrecondition::None,
                    )
                    .await?;
                Ok(authorizer(true))
            }
        })
        .await;
    assert!(result.is_err());
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
}

#[tokio::test]
async fn stale_candidate_reloads_permissions_before_retrying() {
    let AllocatedCommand {
        catalog: backend,
        writer,
        ..
    } = allocated_command().await;
    let writer = Arc::new(writer);
    let caller = writer.clone();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let resume = Arc::new(tokio::sync::Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let load = {
        let (entered, resume, calls) = (entered.clone(), resume.clone(), calls.clone());
        move |request: ControlPlaneScope| {
            let (entered, resume, calls) = (entered.clone(), resume.clone(), calls.clone());
            async move {
                assert_eq!(request, scope());
                let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                if first {
                    entered.add_permits(1);
                    resume.acquire().await.unwrap().forget();
                }
                Ok(authorizer(first))
            }
        }
    };
    backend.counts.reset();
    let task = tokio::spawn(async move {
        caller
            .create_schema("parent", "stale", None, options("alice", "stale"), load)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let mut competitor = writer.authority.begin_points().await.unwrap();
    competitor
        .put("unrelated", b"advance".to_vec())
        .await
        .unwrap();
    let (winner, _) = competitor.publish().await.unwrap();
    resume.add_permits(1);
    let denied = task.await.unwrap();
    assert!(
        matches!(
            &denied,
            Err(CatalogError::RequestFailed {
                http_status: 403,
                ..
            })
        ),
        "expected the new view to deny retry, got {:?}",
        denied.err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        backend.counts.snapshot()[4],
        2,
        "one winner and one stale CAS"
    );
    assert_eq!(
        writer.authority.capture_current().await.unwrap().token(),
        &winner
    );
}

#[tokio::test]
async fn schema_command_reads_and_publishes_bounded_work_across_cardinalities() {
    let mut report = Vec::new();
    for count in [100, 1_000, 100_000] {
        let (backend, writer) = seeded_writer(count).await;
        backend.counts.reset();
        let started = Instant::now();
        let outcome = writer
            .create_schema(
                "parent",
                "new",
                None,
                options("alice", "creation"),
                permitted(),
            )
            .await
            .unwrap();
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let calls = backend.counts.snapshot();
        assert_eq!(outcome.work.put_attempts, 1);
        assert_eq!(outcome.work.head_reads, 1);
        assert_eq!(calls[4], 1);
        assert!(
            outcome.work.range_reads <= 19,
            "depth grew beyond budget at {count}: {:?}",
            outcome.work
        );
        assert!(
            outcome.work.bytes_read <= 260_000 && outcome.work.bytes_hashed <= 45_000,
            "read or hashed too much at {count}: {:?}",
            outcome.work
        );
        assert!(
            outcome.work.rows_examined < 400,
            "unexpected catalog work at {count}: {:?}",
            outcome.work
        );
        report.push(serde_json::json!({
            "unrelated_schemas": count,
            "elapsed_ms": elapsed_ms,
            "engine_work": outcome.work,
            "backend_calls": backend_counts(calls),
        }));
    }
    save_report(
        "indexed-schema-command.json",
        &serde_json::json!({
            "backend": "memory",
            "workload": "one cold indexed create per preloaded catalog",
            "samples": report,
        }),
    );
}
