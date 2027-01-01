//! Explicit delivery through the selected legacy authority and production UC permission source.

use std::{ops::Range, sync::Mutex};

use super::*;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::CatalogAuthorityBindings;
use arco_catalog::event_writer::EventWriter;
use arco_catalog::metastore::ledger::protocol::{
    LEDGER_PROTOCOL_ACTIVATION_PATH, LedgerDrainAttestation, LedgerProtocolActivationV1,
};
use arco_catalog::metastore::slot_intent::metastore_slot_intent_path;
use arco_catalog::tier1_events::CatalogDdlEvent;
use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
use arco_catalog::{CatalogAuthority, Tier1Writer};
use arco_core::storage::ObjectMeta;
use arco_core::{CatalogDomain, EventId};
use arco_uc::{CompiledPermissionSource, MetastorePermissionSource};
use tokio::sync::oneshot;

const ADMIN: &str = "explicit-admin";

/// The file of the table `unaffected`. Two tables cannot share one.
const UNAFFECTED_PATH: &str = "fixtures/unaffected.parquet";

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "keep the lifecycle assertions in commit order"
)]
async fn retirement_preserves_grants_on_other_enrolled_tables() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    activate_owned_ledger(&storage).await;
    table_read_catalog(&storage).await;
    let authority = open(&storage);
    provision_scope(&storage, &authority).await;

    let opts = || {
        WriteOptions::with_idempotency("01924a7c-8d9f-7000-8000-0000000000a1").with_caller(
            CatalogCaller::new(
                ADMIN,
                ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap(),
                None,
            ),
        )
    };
    let table = create(&authority, "orders", opts()).await;
    assert_eq!(table.owner_principal_id.as_deref(), Some(ADMIN));
    let create_event = selected_event(&storage).await;
    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    assert!(ledger.replay().await.unwrap().table_securables.is_empty());

    // Restart after the catalog receipt was committed, before registration began.
    let restarted = open(&storage);
    let replay = create(&restarted, "orders", opts()).await;
    assert_eq!(replay.id, table.id);
    assert_eq!(selected_event(&storage).await, create_event);
    restarted
        .reconcile_table_securable(create_event)
        .await
        .unwrap();
    let registered_at = ledger.latest_watermark().await.unwrap();
    restarted
        .reconcile_table_securable(create_event)
        .await
        .unwrap();
    assert_eq!(ledger.latest_watermark().await.unwrap(), registered_at);
    assert!(
        ledger
            .replay()
            .await
            .unwrap()
            .table_securables
            .contains_key(&table.id)
    );

    let parquet = single_column_parquet();
    for path in [OBJECT_PATH, UNAFFECTED_PATH] {
        storage
            .put_raw(path, parquet.clone(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    let router = production_rs256_router(backend.clone(), STORAGE_ROOT);
    let jwt = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    let grant_uri = format!(
        "{}/{}",
        extension_path("table-select-grants", &table.id),
        READER
    );
    let grant = || {
        Request::put(grant_uri.as_str())
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", table_read_rs256_jwt(TENANT, WORKSPACE, ADMIN)),
            )
            .body(Body::empty())
            .unwrap()
    };
    let read = |id: &str| table_read_bearer_request(id, &jwt, &json!({}));

    // The old storage-governance projection cannot be served under the new ledger head.
    assert_eq!(
        router
            .clone()
            .oneshot(read(&table.id))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        router.clone().oneshot(grant()).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    // Main requires exact TABLE MANAGE to assign SELECT. Model explicit
    // administration via the ledger, with no owner-derived row.
    append(
        &storage,
        [explicit_grant(&table.id, "TABLE", ADMIN, "MANAGE")],
    )
    .await;
    assert_eq!(
        router.clone().oneshot(grant()).await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let response = router.clone().oneshot(read(&table.id)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), 64 * 1024).await.unwrap(),
        parquet
    );

    let unaffected = create(&restarted, "unaffected", WriteOptions::default()).await;
    restarted
        .reconcile_table_securable(selected_event(&storage).await)
        .await
        .unwrap();
    append(
        &storage,
        [explicit_grant(&unaffected.id, "TABLE", READER, "SELECT")],
    )
    .await;
    publish(&storage).await;

    let renamed = restarted
        .rename_table(
            "default",
            "analytics",
            "orders",
            "renamed",
            WriteOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(renamed.id, table.id);
    restarted
        .reconcile_table_securable(selected_event(&storage).await)
        .await
        .unwrap();
    assert_eq!(
        router
            .clone()
            .oneshot(read(&renamed.id))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let other = ScopedStorage::new(backend, TENANT, "other-workspace").unwrap();
    table_read_catalog(&other).await;
    assert!(
        open(&other)
            .reconcile_table_securable(create_event)
            .await
            .is_err()
    );
    assert!(
        MetastoreLedger::new(other)
            .unwrap()
            .replay()
            .await
            .unwrap()
            .table_securables
            .is_empty()
    );

    restarted
        .drop_table("default", "analytics", "renamed", WriteOptions::default())
        .await
        .unwrap();
    let bindings = CatalogAuthorityBindings::default();
    let report = deliver_selected_table_securables(&storage, &bindings, 32)
        .await
        .unwrap();
    assert_eq!(report.retired, 1);
    restarted
        .reconcile_table_securable(create_event)
        .await
        .unwrap();
    let retired = ledger.replay().await.unwrap();
    assert!(retired.table_securables.get(&table.id).unwrap().retired);
    assert!(!retired.catalog_objects.contains_key(&table.id));

    let permission_source = MetastorePermissionSource::new(storage.backend().clone());
    assert!(retired.grants.values().any(|grant| {
        grant.object_id == table.id
            && grant.principal_id == READER
            && grant.lifecycle_state == LifecycleState::Active
    }));
    let permissions = permission_source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .unwrap();
    assert_eq!(
        permissions
            .rows_for_principal_object_privilege(
                READER,
                &table.id,
                "TABLE",
                arco_catalog::authz::privileges::Privilege::Select,
            )
            .count(),
        0,
    );

    let replacement = create(&restarted, "renamed", WriteOptions::default()).await;
    assert_ne!(replacement.id, table.id);
    restarted
        .reconcile_table_securable(selected_event(&storage).await)
        .await
        .unwrap();
    publish(&storage).await;
    assert_eq!(
        router
            .clone()
            .oneshot(read(&unaffected.id))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        router
            .oneshot(read(&replacement.id))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn retired_grant_is_inert_after_either_owned_slot_order() {
    for drop_first in [false, true] {
        assert_inert_grant_after_slot_recovery(drop_first).await;
    }
}

async fn assert_inert_grant_after_slot_recovery(drop_first: bool) {
    let backend = Arc::new(WithheldReservation::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    activate_owned_ledger(&storage).await;
    table_read_catalog(&storage).await;
    let authority = open(&storage);
    let table = create(&authority, "orders", WriteOptions::default()).await;
    let create_event = selected_event(&storage).await;
    let unaffected = create(&authority, "unaffected", WriteOptions::default()).await;
    authority
        .reconcile_table_securable(selected_event(&storage).await)
        .await
        .unwrap();
    append(
        &storage,
        [
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: READER.into(),
                name: READER.into(),
                principal_kind: PrincipalKind::User,
                owner: String::new(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
            explicit_grant(&table.id, "TABLE", READER, "SELECT"),
            explicit_grant(&unaffected.id, "TABLE", READER, "SELECT"),
        ],
    )
    .await;

    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    let baseline = ledger.latest_watermark().await.unwrap().unwrap().sequence;
    let bindings = CatalogAuthorityBindings::default();
    deliver_selected_table_securables(&storage, &bindings, 32)
        .await
        .unwrap();
    authority
        .drop_table("default", "analytics", "orders", WriteOptions::default())
        .await
        .unwrap();

    let slot = baseline + 1;
    let entered = backend.withhold(format!(
        "{}/ledger/metastore-sequences/{slot:020}.event_id",
        storage.scope().prefix()
    ));
    let first = {
        let storage = storage.clone();
        let authority = authority.clone();
        let bindings = bindings.clone();
        tokio::spawn(async move {
            if drop_first {
                deliver_selected_table_securables(&storage, &bindings, 32)
                    .await
                    .map(|_| ())
            } else {
                authority.reconcile_table_securable(create_event).await
            }
        })
    };
    tokio::time::timeout(Duration::from_secs(10), entered)
        .await
        .expect("first writer reached slot reservation")
        .expect("first writer is parked");
    assert!(
        storage
            .head_raw(&metastore_slot_intent_path(slot))
            .await
            .unwrap()
            .is_some()
    );

    if drop_first {
        authority
            .reconcile_table_securable(create_event)
            .await
            .unwrap();
    } else {
        deliver_selected_table_securables(&storage, &bindings, 32)
            .await
            .unwrap();
    }
    first.abort();
    assert!(
        first
            .await
            .expect_err("first response was lost")
            .is_cancelled()
    );

    let resumed = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    deliver_selected_table_securables(&resumed, &bindings, 32)
        .await
        .unwrap();
    authority
        .reconcile_table_securable(create_event)
        .await
        .unwrap();
    let settled = ledger.latest_watermark().await.unwrap().unwrap();
    assert_eq!(settled.sequence, baseline + if drop_first { 1 } else { 2 });
    assert_retired_grant_is_inert(&ledger, backend, &table.id, &unaffected.id).await;
}

async fn assert_retired_grant_is_inert(
    ledger: &MetastoreLedger,
    backend: Arc<dyn StorageBackend>,
    retired: &str,
    unaffected: &str,
) {
    let state = ledger.replay().await.unwrap();
    assert!(state.grants.values().any(|grant| {
        grant.object_id == retired
            && grant.object_type == "TABLE"
            && grant.principal_id == READER
            && grant.privilege == "SELECT"
            && grant.lifecycle_state == LifecycleState::Active
    }));
    let permissions = MetastorePermissionSource::new(backend)
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .unwrap();
    let select_rows = |id: &str| {
        permissions
            .rows_for_principal_object_privilege(
                READER,
                id,
                "TABLE",
                arco_catalog::authz::privileges::Privilege::Select,
            )
            .count()
    };
    assert_eq!(select_rows(retired), 0);
    assert_eq!(select_rows(unaffected), 1);
}

// Pause one writer after its owned intent has landed and let the next writer
// adopt that intent through the same storage before the paused call is lost.
#[derive(Debug, Default)]
struct WithheldReservation {
    inner: MemoryBackend,
    withheld: Mutex<Option<(String, oneshot::Sender<()>)>>,
}

impl WithheldReservation {
    fn withhold(&self, path: String) -> oneshot::Receiver<()> {
        let (entered, reached) = oneshot::channel();
        assert!(
            self.withheld
                .lock()
                .unwrap()
                .replace((path, entered))
                .is_none()
        );
        reached
    }
}

#[async_trait::async_trait]
impl StorageBackend for WithheldReservation {
    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let paused = {
            let mut withheld = self.withheld.lock().unwrap();
            if withheld.as_ref().is_some_and(|(key, _)| key == path) {
                withheld.take()
            } else {
                None
            }
        };
        if let Some((_, entered)) = paused {
            entered.send(()).expect("test waits for the reservation");
            std::future::pending::<()>().await;
        }
        self.inner.put(path, bytes, precondition).await
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn schema_cascade_uses_its_selected_table_drop_witness() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).unwrap();
    activate_owned_ledger(&storage).await;
    table_read_catalog(&storage).await;
    let authority = open(&storage);
    let table = create(&authority, "orders", WriteOptions::default()).await;
    let registered = selected_event(&storage).await;
    authority
        .delete_schema("default", "analytics", true, WriteOptions::default())
        .await
        .unwrap();
    let report =
        deliver_selected_table_securables(&storage, &CatalogAuthorityBindings::default(), 32)
            .await
            .unwrap();
    assert_eq!(report.retired, 1);
    let writer = EventWriter::new(storage.clone());
    // An event file on its own is not a commit.
    let unwitnessed = writer
        .append(
            CatalogDomain::Catalog,
            &CatalogDdlEvent::TableDropped {
                table_id: table.id.clone(),
                namespace_id: table.namespace_id,
                table_name: table.name,
            },
        )
        .await
        .unwrap();
    assert!(
        authority
            .reconcile_table_securable(unwitnessed)
            .await
            .is_err()
    );
    authority
        .reconcile_table_securable(registered)
        .await
        .unwrap();
    let state = MetastoreLedger::new(storage)
        .unwrap()
        .replay()
        .await
        .unwrap();
    assert!(state.table_securables.get(&table.id).unwrap().retired);
}

#[tokio::test]
async fn cascade_drop_witness_retires_even_if_create_delivery_is_late() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).unwrap();
    activate_owned_ledger(&storage).await;
    table_read_catalog(&storage).await;
    let authority = open(&storage);
    let table = create(&authority, "orders", WriteOptions::default()).await;
    let registered = selected_event(&storage).await;
    let writer = EventWriter::new(storage.clone());
    let before = writer.list_events(CatalogDomain::Catalog).await.unwrap();
    authority
        .delete_schema("default", "analytics", true, WriteOptions::default())
        .await
        .unwrap();
    for path in writer.list_events(CatalogDomain::Catalog).await.unwrap() {
        if before.contains(&path) {
            continue;
        }
        let bytes = writer.read_event_file(&path).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        if value["payload"]["kind"] == "table_dropped" {
            let id = path
                .rsplit('/')
                .next()
                .unwrap()
                .strip_suffix(".json")
                .unwrap()
                .parse()
                .unwrap();
            authority.reconcile_table_securable(id).await.unwrap();
        }
    }
    // An event file on its own is not a commit.
    let unwitnessed = writer
        .append(
            CatalogDomain::Catalog,
            &CatalogDdlEvent::TableDropped {
                table_id: table.id.clone(),
                namespace_id: table.namespace_id,
                table_name: table.name,
            },
        )
        .await
        .unwrap();
    assert!(
        authority
            .reconcile_table_securable(unwitnessed)
            .await
            .is_err()
    );
    authority
        .reconcile_table_securable(registered)
        .await
        .unwrap();
    let state = MetastoreLedger::new(storage)
        .unwrap()
        .replay()
        .await
        .unwrap();
    assert!(state.table_securables.get(&table.id).unwrap().retired);
}

fn open(storage: &ScopedStorage) -> CatalogAuthority {
    CatalogAuthority::legacy_existing(
        storage.clone(),
        Arc::new(Tier1Compactor::new(storage.clone())),
    )
}

async fn create(
    authority: &CatalogAuthority,
    name: &str,
    opts: WriteOptions,
) -> arco_catalog::Table {
    let path = if name == "unaffected" {
        UNAFFECTED_PATH
    } else {
        OBJECT_PATH
    };
    authority
        .register_table(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: name.into(),
                description: None,
                location: Some(format!(
                    "{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/{path}"
                )),
                format: Some("parquet".into()),
                table_type: None,
                properties: None,
                columns: vec![revenue_column()],
            },
            opts,
        )
        .await
        .unwrap()
}

async fn provision_scope(storage: &ScopedStorage, authority: &CatalogAuthority) {
    let catalog = authority.get_catalog("default").await.unwrap().unwrap();
    let schema = authority
        .get_schema("default", "analytics")
        .await
        .unwrap()
        .unwrap();
    let mut provision = table_read_storage_mutations(STORAGE_ROOT, TENANT, WORKSPACE)
        .into_iter()
        .map(|(_, mutation)| mutation)
        .collect::<Vec<_>>();
    for id in [READER, ADMIN] {
        provision.push(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: id.into(),
            name: id.into(),
            principal_kind: PrincipalKind::User,
            owner: String::new(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }));
    }
    for (id, kind, name, usage) in [
        (catalog.id, "CATALOG", "default", "USE_CATALOG"),
        (schema.id, "SCHEMA", "default.analytics", "USE_SCHEMA"),
    ] {
        provision.push(MetastoreMutation::CatalogObjectUpserted(
            CatalogObjectRecord {
                object_id: id.clone(),
                object_type: kind.into(),
                qualified_name: name.into(),
                owner: String::new(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            },
        ));
        provision.push(explicit_grant(&id, kind, READER, usage));
    }
    append(storage, provision).await;
    publish(storage).await;
}

async fn selected_event(storage: &ScopedStorage) -> EventId {
    Tier1Writer::new(storage.clone())
        .read_manifest()
        .await
        .unwrap()
        .catalog
        .watermark_event_id
        .unwrap()
        .parse()
        .unwrap()
}

async fn activate_owned_ledger(storage: &ScopedStorage) {
    let record = LedgerProtocolActivationV1::first(
        storage.scope(),
        LedgerDrainAttestation {
            attested_by: "operator".into(),
            deployment_id: "test".into(),
            statement: "fresh isolated test scope".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            serde_json::to_vec_pretty(&record).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "fresh isolated test scope".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec_pretty(&marker).unwrap().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
}

async fn append(storage: &ScopedStorage, mutations: impl IntoIterator<Item = MetastoreMutation>) {
    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap();
    for mutation in mutations {
        let (_, sequence) = ledger.governance_mutation_view().await.unwrap();
        ledger
            .append_owned(&MetastoreEvent::new_scoped(
                &scope,
                EventId::generate().to_string(),
                sequence,
                mutation,
            ))
            .await
            .unwrap();
    }
}

fn explicit_grant(id: &str, kind: &str, principal: &str, privilege: &str) -> MetastoreMutation {
    MetastoreMutation::GrantUpserted(GrantRecord {
        grant_id: format!("{id}-{privilege}-{principal}"),
        object_id: id.into(),
        object_type: kind.into(),
        principal_id: principal.into(),
        privilege: privilege.into(),
        owner: ADMIN.into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
        identity_cut: None,
    })
}

async fn publish(storage: &ScopedStorage) {
    publish_current_metastore_projection(storage, &ProjectionRegistry::default())
        .await
        .unwrap();
}
