use std::collections::BTreeMap;
use std::hash::{Hash as _, Hasher as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arco_core::{CatalogPaths, WritePrecondition};
use arco_indexed_state::RecordDigest;

use super::*;
use crate::authz::compiler::{
    PermissionCompileInput, SecurableObject, TypedIndexInput, compile_permissions,
    compile_typed_index,
};
use crate::authz::decision::IdentityBinding;
use crate::authz::enforce::{DecisionMode, PermissionView};
use crate::authz::formats::{MarkerAttestation, publish_format_marker};
use crate::authz::{
    access::CatalogOperation,
    enforce::AccessRequest,
    securable::{ChainElement, SecurableChain, SecurableRef},
    visibility::ResolvedPath,
};
use crate::catalog_authority::indexed_records::{Decision, Permissions, new_guard};
use crate::catalog_authority::schema_point_txn::schema_fixture_rows;
use crate::catalog_authority::{IndexedCatalog, OBJECT_KEY_TAG, object_key};
use crate::identity::memberships::IdentitySnapshot;
use crate::metastore::events::{GrantRecord, LifecycleState, PrincipalKind, PrincipalRecord};
use crate::metastore::ledger::MetastoreLedgerWatermark;
use crate::metastore::replay::MetastoreState;
use crate::state_store::indexed_capture::test_support::Backend;
use crate::storage_allocation::{ALLOCATION_RECORD, CatalogStorageProvisioner, IDENTITY_CLAIM};

mod commit_sizes;
mod disclosure;
mod groups;
mod s3;

const ALLOCATION: Allocation = Allocation::new(OPERATION, arco_indexed_state::FIRST_INCARNATION);
const OPERATION: Uuid = Uuid::from_u128(0x018f0000_0000_7000_8000_000000000002);

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::new("tenant", "request", "indexed-catalog").unwrap()
}

fn binding() -> IdentityBinding {
    IdentityBinding::new("https://issuer.example", "sub")
}

pub(in crate::catalog_authority) fn caller(principal: &str) -> CatalogCaller {
    CatalogCaller::new(principal, scope(), Some(binding()))
}

/// A recent `UUIDv7`, always the same for one label.
pub(in crate::catalog_authority) fn key_of(label: &str) -> String {
    static START_MS: LazyLock<u64> = LazyLock::new(|| Utc::now().timestamp_millis().unsigned_abs());
    let mut hasher = std::hash::DefaultHasher::new();
    label.hash(&mut hasher);
    let mut random = [0; 10];
    for (place, byte) in random.iter_mut().zip(hasher.finish().to_be_bytes()) {
        *place = byte;
    }
    uuid::Builder::from_unix_timestamp_millis(*START_MS, &random)
        .into_uuid()
        .to_string()
}

fn options(principal: &str, label: &str) -> WriteOptions {
    WriteOptions::with_idempotency(key_of(label)).with_caller(caller(principal))
}

/// The evidence of one allow decision.
fn allow(securable: &str, privilege: &str) -> Allow {
    Allow {
        permissions: Permissions {
            sequence: 1_000,
            event_id: "00000000-0000-4000-8000-000000000000".into(),
        },
        decision: Decision {
            id: "01HF7YAT000000000000000000".into(),
            at_ms: 1_700_000_000_000,
            securable: securable.into(),
            privilege: privilege.into(),
            allow_via: "v2".into(),
            reason: "requirements_satisfied".into(),
        },
    }
}

fn schema(created: &IndexedSchemaCommit) -> SchemaBody {
    serde_json::from_str(created.response.get()).unwrap()
}

fn is_refused<T>(result: &Result<T>) -> bool {
    matches!(
        result,
        Err(CatalogError::RequestFailed {
            http_status: 403,
            ..
        })
    )
}

/// The position that HEAD names in every fixture.
fn position() -> MetastoreLedgerWatermark {
    MetastoreLedgerWatermark {
        event_id: "granted".into(),
        sequence: 1,
    }
}

async fn publish_position(authority: &Authority, position: MetastoreLedgerWatermark) {
    let txn = authority.begin_points().await.unwrap();
    let position = arco_indexed_state::Permissions {
        sequence: position.sequence,
        event_id: position.event_id,
    };
    txn.publish_permissions(position).await.0.unwrap();
}

fn authorizer(allowed: bool) -> CatalogAuthorizer {
    authorizer_at(&position(), allowed)
}

fn authorizer_at(position: &MetastoreLedgerWatermark, allowed: bool) -> CatalogAuthorizer {
    authorizer_with_catalog_grant(position, allowed, false)
}

fn authorizer_with_catalog_grant(
    position: &MetastoreLedgerWatermark,
    allowed: bool,
    create_catalog: bool,
) -> CatalogAuthorizer {
    let watermark = position.event_id.as_str();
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
        let mut grants = vec![
            ("parent-id", "CATALOG", "USE_CATALOG"),
            ("parent-id", "CATALOG", "CREATE_SCHEMA"),
        ];
        if create_catalog && principal == "alice" {
            grants.push(("indexed-catalog", "METASTORE", "CREATE_CATALOG"));
        }
        for (object_id, object_type, privilege) in grants {
            let grant_id = format!("{principal}-{privilege}");
            metastore.grants.insert(
                grant_id.clone(),
                GrantRecord {
                    grant_id,
                    object_id: object_id.into(),
                    object_type: object_type.into(),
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
        PermissionView::new(scope(), Arc::new(legacy), Arc::new(typed))
            .unwrap()
            .with_sequence(position.sequence),
        DecisionMode::Enforce,
        false,
    )
}

fn permitted()
-> impl Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> std::future::Ready<Result<CatalogAuthorizer>>
{
    |request, named| {
        assert_eq!((request, named), (scope(), position()));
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

/// The fixture's rows as the indexed adapter stores them, with their guards.
fn indexed_rows(count: usize) -> BTreeMap<String, Vec<u8>> {
    let mut rows = BTreeMap::new();
    for (raw, bytes) in schema_fixture_rows(count).unwrap() {
        if let [OBJECT_KEY_TAG, kind, ..] = raw.as_slice() {
            let row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let id = row.get("id").and_then(serde_json::Value::as_str).unwrap();
            let (guard, value) = new_guard(*kind, id, "owner").unwrap();
            rows.insert(guard, value.to_vec());
        }
        rows.insert(key(&raw), to_stored(&raw, bytes).unwrap().to_vec());
    }
    rows
}

/// Every cell that the revision of `token` wrote.
async fn written(authority: &Authority, token: &Token) -> BTreeMap<String, serde_json::Value> {
    let mut cells = BTreeMap::new();
    for (from, to) in [("a", "kv/"), ("kv/", "kv0"), ("kv0", "z")] {
        let rows = authority.scan_at(token, from, to, 128).await.unwrap();
        assert!(rows.complete);
        for (name, bytes) in rows.entries {
            let mut txn = authority.begin_points().await.unwrap();
            assert_eq!(txn.base_token(), token, "only for the current revision");
            let (_, generation) = txn.get(&name).await.unwrap().unwrap();
            if generation == Some(token.revision()) {
                cells.insert(name, serde_json::from_slice(&bytes).unwrap());
            }
        }
    }
    cells
}

/// Checks that a create wrote its five cells, or four without a key, and that
/// they agree with each other. Returns the audit row.
async fn assert_commit_records(
    storage: ScopedStorage,
    created: &IndexedSchemaCommit,
    label: Option<&str>,
) -> serde_json::Value {
    let schema = schema(created);
    let source = &created.revision;
    let fresh = Authority::new(storage, ALLOCATION);
    let read = |name: String| {
        let fresh = &fresh;
        async move {
            let (bytes, _) = fresh.get_at(source, &name).await.unwrap();
            bytes.map(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).unwrap())
        }
    };
    let text = |row: &serde_json::Value, field: &str| row.get(field).cloned().unwrap();
    let row = read(key(&object_key(SCHEMA_KIND, &schema.id)))
        .await
        .unwrap();
    assert_eq!(text(&row, "name"), schema.name);
    let name = name_index_key(SCHEMA_KIND, Some("parent-id"), &schema.name);
    assert_eq!(
        read(key(&name)).await.unwrap(),
        serde_json::json!({"version": 1, "id": schema.id})
    );
    assert_eq!(
        read(format!("guard/2/{}", schema.id)).await.unwrap(),
        serde_json::json!({"version": 1, "owner": "alice", "state": "active"})
    );
    let audit = read(format!("audit/{:020}/00", source.revision()))
        .await
        .unwrap();
    assert_eq!(text(&audit, "commit_id"), source.logical_id());
    assert_eq!(text(&audit, "revision"), source.revision());
    assert_eq!(text(&audit, "principal"), "alice");
    assert_eq!(text(&audit, "identity"), "unchecked");
    assert_eq!(
        text(&audit, "permissions"),
        serde_json::json!({"sequence": 1, "event_id": "granted"})
    );
    let decision = audit.pointer("/decisions/0").unwrap();
    assert_eq!(text(decision, "securable"), "CATALOG:parent-id");
    assert_eq!(
        text(&audit, "receipt"),
        serde_json::json!(label.map(key_of))
    );
    if let Some(label) = label {
        let principal = fresh.record_digest(RecordDigest::Principal, b"alice");
        let place = key_of(label).replace('-', "");
        let receipt = read(format!("receipt/{place}/{principal}")).await.unwrap();
        for field in ["commit_id", "revision", "command", "request_digest"] {
            assert_eq!(text(&receipt, field), text(&audit, field), "{field}");
        }
        assert_eq!(text(&receipt, "target"), "CATALOG:parent-id");
        let result: serde_json::Value = serde_json::from_str(created.response.get()).unwrap();
        assert_eq!(receipt.pointer("/result/body"), Some(&result));
    }
    audit
}

async fn activate_and_seed_parent(storage: &ScopedStorage) {
    activate(storage).await;
    put_rows(storage, indexed_rows(0)).await;
    publish_position(&Authority::new(storage.clone(), ALLOCATION), position()).await;
}

/// Replaces rows in one revision, as a later command would.
async fn put_rows(
    storage: &ScopedStorage,
    rows: impl IntoIterator<Item = (String, Vec<u8>)>,
) -> Token {
    let setup = Authority::new(storage.clone(), ALLOCATION);
    let mut txn = setup.begin_points().await.unwrap();
    for (name, bytes) in rows {
        txn.put(&name, bytes).await.unwrap();
    }
    txn.publish().await.unwrap().0
}

fn guard_row(owner: &str, state: &str) -> (String, Vec<u8>) {
    let row = format!("{{\"version\":1,\"owner\":\"{owner}\",\"state\":\"{state}\"}}");
    ("guard/1/parent-id".into(), row.into_bytes())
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
    let fresh_owner = || {
        CatalogStorageProvisioner::new_indexed_metastore(
            registry.clone(),
            catalog.clone(),
            &scope(),
            "s3://catalog",
            OPERATION,
        )
        .unwrap()
    };
    let owner = fresh_owner();
    owner.provision().await.unwrap();
    let storage = ScopedStorage::new_metastore_scoped(catalog.clone(), &scope()).unwrap();
    let owner = if let Some(count) = pack_schemas {
        // Replace only the empty bootstrap of this isolated fixture before opening it.
        storage.delete(arco_indexed_state::HEAD).await.unwrap();
        activate(&storage).await;
        let authority = Authority::new(storage.clone(), ALLOCATION);
        initialize_rows(&authority, count).await;
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("fixture", b"packed".to_vec()).await.unwrap();
        txn.publish().await.unwrap();
        authority.pack().await.unwrap();
        // The provisioner witnessed the original bootstrap. Only a cold
        // process can open this fixture's deliberately replaced history.
        assert!(owner.open_indexed_schema_writer().await.is_err());
        fresh_owner()
    } else {
        activate_and_seed_parent(&storage).await;
        owner
    };
    let writer = owner.open_indexed_schema_writer().await.unwrap();
    AllocatedCommand {
        registry,
        catalog,
        storage,
        writer,
    }
}

/// The catalog commands on a fresh allocation where alice may create catalogs.
pub(in crate::catalog_authority) async fn open_catalog() -> (Arc<Backend>, IndexedCatalog) {
    let fixture = allocated_command().await;
    let owner = CatalogStorageProvisioner::new_indexed_metastore(
        fixture.registry,
        fixture.catalog.clone(),
        &scope(),
        "s3://catalog",
        OPERATION,
    )
    .unwrap();
    (fixture.catalog, owner.open_indexed_catalog().await.unwrap())
}

pub(in crate::catalog_authority) fn catalog_creator(
    position: &MetastoreLedgerWatermark,
) -> CatalogAuthorizer {
    authorizer_with_catalog_grant(position, true, true)
}

#[path = "../../../../arco-indexed-state/tests/support/etags.rs"]
mod etags;
#[path = "../../../../arco-indexed-state/tests/support/faults.rs"]
mod faults;

#[tokio::test]
async fn an_expired_retry_cannot_publish_but_replays_a_late_receipt() {
    use crate::catalog_authority::indexed_records::KEY_WINDOW_NOW_MS;
    use arco_core::storage::WriteResult;

    let fixture = Box::pin(allocated_command()).await;
    let data = Arc::new(faults::Faults::new(
        Arc::new(etags::Etags(fixture.catalog)),
        1,
    ));
    let owner = CatalogStorageProvisioner::new_indexed_metastore(
        fixture.registry,
        data.clone(),
        &scope(),
        "s3://catalog",
        OPERATION,
    )
    .unwrap();
    let catalog = owner.open_indexed_catalog().await.unwrap();
    let key = key_of("sales");
    let create = || {
        catalog.create_catalog("sales", caller("alice"), &key, |_, position| {
            std::future::ready(Ok(catalog_creator(&position)))
        })
    };
    let puts = || {
        data.log()
            .into_iter()
            .filter(|r| {
                matches!(
                    r.kind,
                    faults::Kind::CreatePut | faults::Kind::ConditionalPut
                )
            })
            .count()
    };
    let mut original = data.fail_write_and_land_later("/indexed/head", 1);
    assert!(matches!(
        create().await,
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert_eq!(puts(), 1);

    // Age only admission, leaving the receipt inside its longer retention period.
    let expired = Utc::now().timestamp_millis() + 23 * 60 * 60 * 1000 + 1;
    KEY_WINDOW_NOW_MS
        .scope(expired, async {
            assert!(matches!(
                create().await,
                Err(CatalogError::OutcomeUnavailable { .. })
            ));
            assert_eq!(puts(), 1);
            assert!(matches!(
                original.land().await.unwrap(),
                WriteResult::Success { .. }
            ));
            let replay = create().await.unwrap();
            assert!(replay.get().contains("sales"));
            assert_eq!(replay.get(), create().await.unwrap().get());
            assert_eq!(puts(), 1);
        })
        .await;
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
    assert!(created.revision.committed_at_ms() > 0);

    assert_commit_records(storage, &created, Some("sale")).await;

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
    assert_eq!(retry.response.get(), created.response.get());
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
    assert!(matches!(
        changed,
        Err(CatalogError::PreconditionFailed { .. })
    ));
    // Another caller's use of the same key is an unrelated, new request.
    let different_caller = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("bob", "sale"),
            permitted(),
        )
        .await;
    assert!(matches!(
        different_caller,
        Err(CatalogError::AlreadyExists { .. })
    ));
    let revoked = writer
        .create_schema(
            "parent",
            "sales",
            Some("first"),
            options("alice", "sale"),
            |_, _| async { Ok(authorizer(false)) },
        )
        .await;
    assert!(is_refused(&revoked));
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
    // Pin before admission, then pin again after publication for disclosure.
    assert_eq!(result.work.head_reads, 2);
    assert_eq!(result.work.put_attempts, 1);
    let registry_calls = registry.counts.snapshot();
    let catalog_calls = catalog.counts.snapshot();
    assert!(
        matches!(registry_calls, [2, 0, 0, 0, 0, _, _]),
        "{registry_calls:?}"
    );
    assert!(
        matches!(catalog_calls, [4, 0, 0, 3, 1, _, _]),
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
        let before = fixture
            .storage
            .get_raw(arco_indexed_state::HEAD)
            .await
            .unwrap();
        fixture.registry.counts.reset();
        fixture.catalog.counts.reset();
        let result = fixture
            .writer
            .create_schema(
                "parent",
                "blocked",
                None,
                options("alice", "blocked"),
                |_, _| {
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
        assert!(
            matches!(result, Err(CatalogError::Storage { .. })),
            "expected a preflight refusal after {key} changed, got {:?}",
            result.err()
        );
        assert_eq!(
            fixture
                .storage
                .get_raw(arco_indexed_state::HEAD)
                .await
                .unwrap(),
            before
        );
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
async fn permission_head_cas_distinguishes_preflight_from_an_unclear_submission() {
    let next = arco_indexed_state::Permissions {
        sequence: 2,
        event_id: "revoked".into(),
    };
    let fixture = allocated_command().await;
    let txn = fixture.writer.authority.begin_points().await.unwrap();
    fixture.storage.delete(IDENTITY_CLAIM).await.unwrap();
    fixture.catalog.counts.reset();
    let (outcome, work) = txn.publish_permissions(next.clone()).await;
    assert!(matches!(outcome, Err(Error::Storage(_))), "{outcome:?}");
    assert_eq!((work.put_attempts, work.put_bytes), (0, 0));
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);

    // After submission both transport failures look the same. Only a fresh
    // pin can distinguish a lost request from a lost success reply.
    for lands in [false, true] {
        let fixture = allocated_command().await;
        let authority = &fixture.writer.authority;
        let txn = authority.begin_points().await.unwrap();
        let previous = txn.permissions().unwrap().clone();
        let base = txn.base_token().clone();
        fixture.catalog.counts.reset();
        fixture.catalog.lose("/indexed/head", lands);
        let (outcome, work) = txn.publish_permissions(next.clone()).await;
        assert!(matches!(outcome, Err(Error::Ambiguous)), "{outcome:?}");
        let counts = fixture.catalog.counts.snapshot();
        assert_eq!((work.put_attempts, counts[4]), (1, 1));
        assert!(work.put_bytes > 0);
        assert_eq!(work.put_bytes, counts[6]);
        let observed = authority.begin_points().await.unwrap();
        assert_eq!(observed.base_token(), &base);
        assert_eq!(
            observed.permissions(),
            Some(if lands { &next } else { &previous })
        );
    }
}

#[tokio::test]
async fn maintenance_rechecks_the_allocation_after_uploading_a_pack() {
    let fixture = allocated_command().await;
    let registry = ScopedStorage::new_metastore_scoped(fixture.registry, &scope()).unwrap();
    let before = fixture
        .storage
        .get_raw(arco_indexed_state::HEAD)
        .await
        .unwrap();
    let (uploaded, resume) = fixture.catalog.arm("/indexed/packs/", false);
    fixture.catalog.counts.reset();
    let authority = fixture.writer.authority;
    let packing = tokio::spawn(async move { authority.pack().await });
    tokio::time::timeout(Duration::from_secs(5), uploaded)
        .await
        .unwrap()
        .unwrap();
    registry.delete(ALLOCATION_RECORD).await.unwrap();
    resume.send(()).unwrap();

    let outcome = packing.await.unwrap();
    assert!(matches!(outcome, Err(Error::Storage(_))), "{outcome:?}");
    // The uploaded pack remains unselected. No HEAD write was submitted.
    assert_eq!(fixture.catalog.counts.snapshot()[4], 1);
    assert_eq!(
        fixture.storage.list("indexed/packs").await.unwrap().len(),
        1
    );
    assert_eq!(
        fixture
            .storage
            .get_raw(arco_indexed_state::HEAD)
            .await
            .unwrap(),
        before
    );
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
            |_, _| {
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
    (backend, IndexedSchemaWriter::new(storage, None, ALLOCATION))
}

async fn initialize_rows(authority: &Authority, count: usize) {
    authority
        .initialize_rows_fixture(indexed_rows(count))
        .await
        .unwrap();
    publish_position(authority, position()).await;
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
                // Compare page reads through the checked backend. Keep the same
                // allocation checks on the two command paths.
                fixture.writer.immutable_reads.as_mut().unwrap().pages =
                    arco_core::ScopedAuthorityStore::new(fixture.writer.storage.clone().into());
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
            println!(
                "cold packed create beside {schemas} schemas: {:?}",
                created.work
            );
            assert_eq!(created.work.head_reads, 2);
            assert_eq!(created.work.put_attempts, 1);
            assert_eq!(data[4], 1);
            // See `each_lookup_of_a_cold_create_reads_only_pages_that_no_other_one_read`.
            // Here a small pack has some of the pages.
            assert_eq!(
                created.work.range_reads,
                if schemas == 100 { 2 } else { 24 }
            );
            assert!(created.work.rows_examined < 400);
            assert_commit_records(fixture.storage, &created, Some("cold")).await;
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
    );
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
    // Warm this writer too. Cached page and receipt lookups must not
    // suppress the post-read allocation check.
    let warmed = fixture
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
    assert_eq!(warmed.revision, original.revision);
    let registry = ScopedStorage::new_metastore_scoped(fixture.registry, &scope()).unwrap();
    fixture.catalog.counts.reset();
    let result = fixture
        .writer
        .create_schema(
            "parent",
            "sales",
            None,
            options("alice", "sales"),
            |_, _| {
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
            },
        )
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
        move |request: ControlPlaneScope, named: MetastoreLedgerWatermark| {
            let (entered, resume, calls) = (entered.clone(), resume.clone(), calls.clone());
            async move {
                assert_eq!(request, scope());
                let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                if first {
                    entered.add_permits(1);
                    resume.acquire().await.unwrap().forget();
                }
                assert_eq!(named.sequence, if first { 1 } else { 2 });
                Ok(authorizer_at(&named, first))
            }
        }
    };
    // A new position keeps the revision, so this stays the selected one.
    let selected = writer.authority.capture_current().await.unwrap();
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
    let revoked = MetastoreLedgerWatermark {
        event_id: "revoked".into(),
        sequence: 2,
    };
    publish_position(&writer.authority, revoked).await;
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
    // Original admission, admission after conflict and final refusal.
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        backend.counts.snapshot()[4],
        2,
        "one new position and one stale CAS"
    );
    assert_eq!(
        writer.authority.capture_current().await.unwrap().token(),
        selected.token()
    );
}

#[tokio::test]
async fn schema_command_reads_and_publishes_bounded_work_across_cardinalities() {
    let mut report = Vec::new();
    for (count, range_reads) in [(100, 1), (1_000, 13), (100_000, 28)] {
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
        println!("first create beside {count} schemas: {:?}", outcome.work);
        assert_eq!(outcome.work.put_attempts, 1);
        assert_eq!(outcome.work.head_reads, 2);
        assert_eq!(calls[4], 1);
        assert_eq!(
            outcome.work.range_reads, range_reads,
            "at {count}: {:?}",
            outcome.work
        );
        // This isolated writer selects one inline HEAD. The final pin reads
        // exactly the bytes just submitted. Keep the old preparation bound.
        assert_eq!(
            outcome.work.put_bytes,
            writer
                .storage
                .get_raw(arco_indexed_state::HEAD)
                .await
                .unwrap()
                .len() as u64
        );
        assert!(
            outcome.work.bytes_read <= 375_000 + outcome.work.put_bytes
                && outcome.work.bytes_hashed <= 60_000,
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

/// Which lookup of a create causes which reads when every page is in a pack.
/// A range read has one page, one pack index or one small pack. A page that an
/// earlier lookup of the same create needed is not read again.
#[tokio::test]
async fn each_lookup_of_a_cold_create_reads_only_pages_that_no_other_one_read() {
    let (_, writer) = seeded_writer(100_000).await;
    let id = Uuid::new_v4().to_string();
    let command = NewSchema {
        id: id.clone(),
        catalog: "parent",
        description: None,
        name: "new",
    };
    let request = Request::freeze(
        &writer.authority,
        "create_schema",
        &command,
        &caller("alice"),
        Some(&key_of("reads")),
    )
    .unwrap();
    let cold = [
        // Only the root: the key is after every key of the records tree.
        ("receipt", 2, 1),
        ("name of the parent", 9, 6),
        ("guard of the parent", 4, 4),
        ("schema", 5, 4),
        ("name", 0, 0),
        ("guard", 0, 0),
        ("audit row", 0, 0),
        // The last page of the catalog tree gets the name.
        ("write schema and name", 4, 4),
        ("write guard", 0, 0),
        // The last page of the records tree gets the receipt.
        ("write receipt and audit row", 4, 4),
    ];
    let warm = cold.map(|(lookup, _, _)| (lookup, 0, 0));
    for expected in [cold, warm] {
        let mut txn = writer.authority.begin_points().await.unwrap();
        let mut before = (0, 0);
        let mut reads = Vec::new();
        let mut step = |lookup: &'static str, txn: &PointTxn| {
            let after = (txn.work().range_reads, txn.work().nodes_authenticated);
            reads.push((lookup, after.0 - before.0, after.1 - before.1));
            before = after;
        };
        assert!(request.original(&mut txn).await.unwrap().is_none());
        step("receipt", &txn);
        let parent = find_catalog(&mut txn, "parent").await.unwrap().unwrap();
        step("name of the parent", &txn);
        let owner = current_owner(&mut txn, CATALOG_KIND, &parent).await;
        assert!(owner.unwrap().is_some());
        step("guard of the parent", &txn);
        for (lookup, key) in [
            ("schema", key(&object_key(SCHEMA_KIND, &id))),
            (
                "name",
                key(&name_index_key(SCHEMA_KIND, Some(&parent), "new")),
            ),
            ("guard", format!("guard/2/{id}")),
            ("audit row", format!("audit/{:020}/00", txn.revision())),
        ] {
            assert!(txn.get(&key).await.unwrap().is_none());
            step(lookup, &txn);
        }
        let created = stage_schema(
            &mut txn,
            &id,
            parent,
            "new",
            None,
            None,
            None,
            request.occurred_at_ms,
            Some("alice"),
        )
        .await
        .unwrap();
        step("write schema and name", &txn);
        stage_guard(&mut txn, SCHEMA_KIND, &id, "alice")
            .await
            .unwrap();
        step("write guard", &txn);
        let body = SchemaBody::new("parent", response_schema(created).unwrap());
        let answer = Answer::schema(&body.unwrap()).unwrap();
        let target = "CATALOG:parent-id";
        request
            .stage_records(&mut txn, target, &answer, &allow(target, "CREATE_SCHEMA"))
            .await
            .unwrap();
        step("write receipt and audit row", &txn);
        assert_eq!(reads, expected, "(lookup, range reads, pages)");
    }
}

/// The keys of the cells that one create writes.
fn cells_of(
    id: &str,
    name: &str,
    revision: u64,
    command: u8,
    receipt: Option<String>,
) -> Vec<String> {
    let mut cells = vec![
        key(&object_key(SCHEMA_KIND, id)),
        key(&name_index_key(SCHEMA_KIND, Some("parent-id"), name)),
        format!("guard/2/{id}"),
        format!("audit/{revision:020}/{command:02}"),
    ];
    cells.extend(receipt);
    cells.sort();
    cells
}

fn receipt_of(authority: &Authority, principal: &str, label: &str) -> String {
    let digest = authority.record_digest(RecordDigest::Principal, principal.as_bytes());
    format!("receipt/{}/{digest}", key_of(label).replace('-', ""))
}

fn without_key(principal: &str) -> WriteOptions {
    WriteOptions::default().with_caller(caller(principal))
}

#[tokio::test]
async fn a_create_writes_exactly_its_own_cells() {
    let fixture = allocated_command().await;
    let authority = Authority::new(fixture.storage.clone(), ALLOCATION);
    for (name, label) in [("keyed", Some("k1")), ("plain", None)] {
        let options = label.map_or_else(|| without_key("alice"), |label| options("alice", label));
        let created = fixture
            .writer
            .create_schema("parent", name, None, options, permitted())
            .await
            .unwrap();
        let receipt = label.map(|label| receipt_of(&authority, "alice", label));
        let cells = written(&authority, &created.revision).await;
        let revision = created.revision.revision();
        assert_eq!(
            cells.keys().cloned().collect::<Vec<_>>(),
            cells_of(&schema(&created).id, name, revision, 0, receipt)
        );
        for (cell, row) in cells {
            assert!(row.get("version").is_some(), "{cell}");
        }
        assert_commit_records(fixture.storage.clone(), &created, label).await;
    }
}

// Low-level engine fixtures stage their own fixed authorization evidence.
async fn stage(
    txn: &mut PointTxn,
    request: &Request,
    command: &NewSchema<'_>,
    id: &str,
    allow: &Allow,
) -> Result<Answer> {
    let answer = stage_create(txn, request, command, id).await?;
    request
        .stage_records(txn, &format!("CATALOG:{id}"), &answer, allow)
        .await?;
    Ok(answer)
}

fn allowed() -> Allow {
    let request = AccessRequest::new(
        CatalogOperation::CreateSchema {
            custom_storage_root: false,
        },
        ResolvedPath::found(
            SecurableChain::metastore("indexed-catalog", None)
                .child(ChainElement::new(
                    SecurableRef::catalog("parent-id"),
                    Some("owner"),
                ))
                .unwrap(),
        ),
        "group",
    );
    Allow::decide(
        &authorizer(true),
        &caller("alice"),
        &request,
        "CATALOG:parent-id",
        "CREATE_SCHEMA",
    )
    .unwrap()
}

#[tokio::test]
async fn creates_share_a_revision_and_two_changes_of_one_object_do_not() {
    let fixture = allocated_command().await;
    let authority = Authority::new(fixture.storage.clone(), ALLOCATION);
    let mut txn = authority.begin_points().await.unwrap();
    let mut expected = Vec::new();
    let mut answers = Vec::new();
    let mut open = true;
    // The second command takes a name that the first one has, so it is excluded.
    for (label, name, id) in [
        ("k1", "a", "id-1"),
        ("k2", "a", "id-2"),
        ("k3", "b", "id-3"),
    ] {
        if !open {
            txn.next_command().unwrap();
        }
        let command = NewSchema {
            id: id.into(),
            catalog: "parent",
            description: None,
            name,
        };
        let key = key_of(label);
        let caller = caller("alice");
        let request =
            Request::freeze(&authority, "create_schema", &command, &caller, Some(&key)).unwrap();
        let number = txn.command();
        match stage(&mut txn, &request, &command, "parent-id", &allowed()).await {
            Ok(answer) => {
                let receipt = Some(receipt_of(&authority, "alice", label));
                expected.extend(cells_of(id, name, txn.revision(), number, receipt));
                answers.push((label, name, answer.body));
                open = false;
            }
            Err(error) => {
                assert!(matches!(error, CatalogError::AlreadyExists { .. }));
                assert_eq!(label, "k2");
                txn.exclude_command();
                open = true;
            }
        }
    }
    assert_eq!(answers.len(), 2);
    // A later change of an object that this revision already wrote must wait.
    txn.next_command().unwrap();
    let again = txn.put("guard/2/id-1", b"{}".to_vec()).await;
    assert!(matches!(again, Err(Error::NextRevision)));
    txn.exclude_command();
    let (revision, _) = txn.publish().await.unwrap();

    let cells = written(&authority, &revision).await;
    expected.sort();
    assert_eq!(cells.into_keys().collect::<Vec<_>>(), expected);
    for (label, name, body) in answers {
        let replay = fixture
            .writer
            .create_schema("parent", name, None, options("alice", label), permitted())
            .await
            .unwrap();
        assert_eq!(replay.response.get(), body.get());
        assert_eq!(replay.revision, revision);
    }
}

#[tokio::test]
async fn one_key_belongs_to_each_caller_alone() {
    let fixture = allocated_command().await;
    let create = |who: &'static str, name: &'static str| {
        let writer = &fixture.writer;
        async move {
            writer
                .create_schema("parent", name, None, options(who, "same"), permitted())
                .await
        }
    };
    let alice = create("alice", "a").await.unwrap();
    let bob = create("bob", "b").await.unwrap();
    for (who, name, first) in [("alice", "a", &alice), ("bob", "b", &bob)] {
        let replay = create(who, name).await.unwrap();
        assert_eq!(replay.response.get(), first.response.get());
        assert_eq!(replay.revision, first.revision);
    }
    for (who, name) in [("alice", "b"), ("bob", "a"), ("alice", "c")] {
        assert!(matches!(
            create(who, name).await,
            Err(CatalogError::PreconditionFailed { .. })
        ));
    }
    let old = uuid::Builder::from_unix_timestamp_millis(1, &[1; 10]).into_uuid();
    let old = WriteOptions::with_idempotency(old.to_string()).with_caller(caller("alice"));
    let late = fixture
        .writer
        .create_schema("parent", "late", None, old, permitted())
        .await;
    assert!(matches!(late, Err(CatalogError::OutcomeUnavailable { .. })));
}

#[tokio::test]
async fn a_replay_is_authorized_on_the_original_parent() {
    let fixture = allocated_command().await;
    let create = |name: &'static str| {
        let writer = &fixture.writer;
        async move {
            writer
                .create_schema("parent", name, None, options("alice", name), permitted())
                .await
        }
    };
    let created = create("sales").await.unwrap();

    // The name moves to a catalog on which the caller has no privilege.
    let (_, owned) = guard_row("owner", "active");
    let name = key(&name_index_key(CATALOG_KIND, None, "parent"));
    let other = b"{\"version\":1,\"id\":\"other-id\"}".to_vec();
    put_rows(
        &fixture.storage,
        [(name, other), ("guard/1/other-id".into(), owned)],
    )
    .await;
    let replay = create("sales").await.unwrap();
    assert_eq!(replay.response.get(), created.response.get());
    assert!(is_refused(&create("new").await));

    // Only the guard of the original parent decides about its replay.
    for state in ["dropped", "released"] {
        put_rows(&fixture.storage, [guard_row("alice", state)]).await;
        assert!(is_refused(&create("sales").await), "{state}");
    }
    let authority = Authority::new(fixture.storage.clone(), ALLOCATION);
    let mut txn = authority.begin_points().await.unwrap();
    assert!(txn.remove("guard/1/parent-id").await.unwrap());
    txn.publish().await.unwrap();
    assert!(is_refused(&create("sales").await), "missing guard");
    put_rows(&fixture.storage, [guard_row("owner", "active")]).await;
    let replay = create("sales").await.unwrap();
    assert_eq!(replay.revision, created.revision);
}

#[tokio::test]
async fn the_guard_and_not_the_row_names_the_owner() {
    let fixture = allocated_command().await;
    // No grant is active, so that only ownership can allow anything.
    let create = |name: &'static str| {
        let writer = &fixture.writer;
        async move {
            writer
                .create_schema("parent", name, None, options("alice", name), |_, _| async {
                    Ok(authorizer(false))
                })
                .await
        }
    };
    assert!(is_refused(&create("sales").await));
    put_rows(&fixture.storage, [guard_row("alice", "active")]).await;
    let created = create("sales").await.unwrap();
    let replay = create("sales").await.unwrap();
    assert_eq!(replay.response.get(), created.response.get());
    put_rows(&fixture.storage, [guard_row("bob", "active")]).await;
    assert!(is_refused(&create("sales").await));
    assert!(is_refused(&create("new").await));
}

#[tokio::test]
async fn a_lost_reply_without_a_key_is_proved_by_the_commit() {
    let fixture = allocated_command().await;
    let writer = Arc::new(fixture.writer);
    let create = |allowed: bool, name: &'static str| {
        let writer = Arc::clone(&writer);
        let calls = AtomicUsize::new(0);
        async move {
            writer
                .create_schema("parent", name, None, without_key("alice"), |_, _| {
                    // Permissions can end between the write and its recovery.
                    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                    async move { Ok(authorizer(first || allowed)) }
                })
                .await
        }
    };
    for (allowed, name) in [(true, "a"), (false, "b")] {
        let (selected, release) = fixture.catalog.arm("/indexed/head", true);
        let active = tokio::spawn(create(allowed, name));
        selected.await.unwrap();
        release.send(()).unwrap();
        let result = active.await.unwrap();
        if allowed {
            let created = result.unwrap();
            assert_commit_records(fixture.storage.clone(), &created, None).await;
        } else {
            assert!(matches!(
                result,
                Err(CatalogError::AmbiguousAuthorityOutcome { .. })
            ));
        }
        // Without a key a second request is a second create.
        assert!(matches!(
            create(true, name).await,
            Err(CatalogError::AlreadyExists { .. })
        ));
    }
}

#[tokio::test]
async fn the_largest_result_is_stored_and_a_larger_one_is_refused_before_any_write() {
    let fixture = allocated_command().await;
    let authority = Authority::new(fixture.storage.clone(), ALLOCATION);
    let create = |name: &'static str, length: usize| {
        let writer = &fixture.writer;
        async move {
            let description = "x".repeat(length);
            writer
                .create_schema(
                    "parent",
                    name,
                    Some(&description),
                    options("alice", name),
                    permitted(),
                )
                .await
        }
    };
    let stored = |created: IndexedSchemaCommit, name: &'static str| {
        let authority = &authority;
        async move {
            let receipt = receipt_of(authority, "alice", name);
            let (bytes, _) = authority.get_at(&created.revision, &receipt).await.unwrap();
            bytes.unwrap().len()
        }
    };
    let small = stored(create("a", 1).await.unwrap(), "a").await;
    let longest = 1 + 2_048 - small;
    let created = create("b", longest).await.unwrap();
    let body = created.response.get().to_owned();
    assert_eq!(stored(created, "b").await, 2_048);
    assert_eq!(create("b", longest).await.unwrap().response.get(), body);

    fixture.catalog.counts.reset();
    let refused = create("c", longest + 1).await;
    assert!(matches!(refused, Err(CatalogError::Validation { .. })));
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
}

/// The limit is one of the stored row. Without a key no row has the response.
#[tokio::test]
async fn a_result_above_the_row_limit_is_refused_only_with_a_key() {
    let fixture = allocated_command().await;
    // JSON writes each of these characters as two.
    let parent = "\"".repeat(255);
    let name = key(&name_index_key(CATALOG_KIND, None, &parent));
    let row = br#"{"version":1,"id":"parent-id"}"#.to_vec();
    put_rows(&fixture.storage, [(name, row)]).await;
    let description = "x".repeat(1_500);
    fixture.catalog.counts.reset();
    let refused = fixture
        .writer
        .create_schema(
            &parent,
            "raw",
            Some(&description),
            options("alice", "large"),
            permitted(),
        )
        .await;
    assert!(matches!(refused, Err(CatalogError::Validation { .. })));
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
    let created = fixture
        .writer
        .create_schema(
            &parent,
            "raw",
            Some(&description),
            without_key("alice"),
            permitted(),
        )
        .await
        .unwrap();
    assert!(created.response.get().len() > 2_048);
    let body = schema(&created);
    assert_eq!(
        (body.catalog, body.description),
        (parent, Some(description))
    );
    assert_eq!(fixture.catalog.counts.snapshot()[4], 1);
}

#[tokio::test]
async fn only_the_position_that_head_names_can_admit_anyone() {
    let fixture = allocated_command().await;
    let create = |loaded: MetastoreLedgerWatermark| {
        let writer = &fixture.writer;
        async move {
            writer
                .create_schema("parent", "new", None, options("alice", "k"), |_, _| {
                    let loaded = loaded.clone();
                    async move { Ok(authorizer_at(&loaded, true)) }
                })
                .await
        }
    };
    let entry = |event_id: &str, sequence| MetastoreLedgerWatermark {
        event_id: event_id.into(),
        sequence,
    };
    fixture.catalog.counts.reset();
    for other in [entry("granted", 2), entry("other", 1), entry("other", 2)] {
        let refused = create(other).await;
        assert!(matches!(
            refused,
            Err(CatalogError::PreconditionFailed { .. })
        ));
    }
    assert_eq!(fixture.catalog.counts.snapshot()[4], 0);
    create(position()).await.unwrap();
}
