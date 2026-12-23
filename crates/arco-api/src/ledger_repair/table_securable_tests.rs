use super::*;

use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::event_writer::EventWriter;
use arco_catalog::metastore::events::{
    CatalogObjectRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
};
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_catalog::tier1_events::CatalogDdlEvent;
use arco_catalog::{
    CatalogAuthority, CatalogError, CatalogPatch, CatalogWriter, RegisterTableInSchemaRequest,
    RegisterTableRequest, SchemaPatch, Table, TablePatch, Tier1Compactor, Tier1Writer,
    WriteOptions,
};
use arco_core::storage_keys::LedgerKey;
use arco_core::{CatalogDomain, CatalogPaths, EventId, MemoryBackend, WritePrecondition};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;

const CURSOR: &str = "admin/table-securable-retirement/v3/cursor.json";
const PRIOR_CURSORS: [&str; 2] = [
    "admin/table-securable-retirement/v1/cursor.json",
    "admin/table-securable-retirement/v2/cursor.json",
];

fn authority(storage: &ScopedStorage) -> CatalogAuthority {
    CatalogAuthority::legacy_existing(
        storage.clone(),
        Arc::new(Tier1Compactor::new(storage.clone())),
    )
}

async fn selected_event(storage: &ScopedStorage) -> Result<EventId> {
    Ok(Tier1Writer::new(storage.clone())
        .read_manifest()
        .await?
        .catalog
        .watermark_event_id
        .context("selected witness")?
        .parse()?)
}

async fn append_fixture(storage: &ScopedStorage, mutation: MetastoreMutation) -> Result<()> {
    let scope = ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let (_, sequence) = ledger.governance_mutation_view().await?;
    ledger
        .append_owned(&MetastoreEvent::new_scoped(
            &scope,
            format!("old-event-{sequence}"),
            sequence,
            mutation,
        ))
        .await?;
    Ok(())
}

async fn initialize(storage: &ScopedStorage) -> Result<CatalogWriter> {
    activate_ledger_protocol(
        storage,
        LedgerDrainAttestation {
            attested_by: "operator".into(),
            deployment_id: "d1".into(),
            statement: "writers drained".into(),
            attested_at_ms: 1,
        },
    )
    .await?;
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )?;
    publish_format_marker(storage, &marker).await?;
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    writer.initialize().await?;
    Ok(writer)
}

async fn prepare(storage: &ScopedStorage) -> Result<CatalogWriter> {
    let writer = initialize(storage).await?;
    writer
        .create_namespace("sales", None, WriteOptions::default())
        .await?;
    Ok(writer)
}

async fn register(writer: &CatalogWriter, name: &str, format: &str) -> Result<Table> {
    Ok(writer
        .register_table(
            RegisterTableRequest {
                namespace: "sales".into(),
                name: name.into(),
                format: Some(format.into()),
                description: None,
                location: None,
                columns: Vec::new(),
            },
            WriteOptions::default(),
        )
        .await?)
}

async fn repair(storage: &ScopedStorage, max_events: usize) -> Result<serde_json::Value> {
    let args = ["acme", "ws", "operator", "--reconcile-table-securables"]
        .map(str::to_owned)
        .into_iter()
        .chain([max_events.to_string()])
        .collect::<Vec<_>>();
    let (_, _, operator, mode) = parse_args(&args)?;
    let (exit, report) = run_scoped(
        storage,
        &CatalogAuthorityBindings::default(),
        operator,
        mode,
        None,
    )
    .await?;
    assert_eq!(exit, ExitCode::SUCCESS);
    Ok(report)
}

#[tokio::test]
async fn maintenance_discovers_and_resumes_without_enrolling_uuids() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), "acme", "ws")?;
    let writer = prepare(&storage).await?;
    let old = register(&writer, "orders", "parquet").await?;
    let delta = register(&writer, "delta_orders", "delta").await?;
    writer
        .drop_table("sales", "delta_orders", WriteOptions::default())
        .await?;
    for format in ["delta", "parquet"] {
        let current = writer
            .update_table(
                "sales",
                "orders",
                TablePatch {
                    format: Some(Some(format.into())),
                    ..TablePatch::default()
                },
                WriteOptions::default(),
            )
            .await?;
        assert_eq!(current.id, old.id);
        assert_eq!(current.format.as_deref(), Some(format));
    }
    writer
        .drop_table("sales", "orders", WriteOptions::default())
        .await?;
    let replacement = register(&writer, "orders", "parquet").await?;
    assert_ne!(old.id, replacement.id);

    // This orphan drop is in storage but no selected commit covers it.
    EventWriter::new(storage.clone())
        .append(
            CatalogDomain::Catalog,
            &CatalogDdlEvent::TableDropped {
                table_id: replacement.id.clone(),
                namespace_id: replacement.namespace_id,
                table_name: replacement.name,
            },
        )
        .await?;

    let mut counts = (0, 0, 0, 0, 0);
    let mut finished = false;
    for _ in 0..16 {
        let resumed = ScopedStorage::new(backend.clone(), "acme", "ws")?;
        let report = repair(&resumed, 1).await?;
        assert_eq!(report["examined"], 1);
        counts.0 += report["deferred_registrations"]
            .as_u64()
            .context("registrations")?;
        counts.1 += report["unsupported_registrations"]
            .as_u64()
            .context("unsupported registrations")?;
        counts.2 += report["non_parquet_updates"]
            .as_u64()
            .context("non-Parquet updates")?;
        counts.3 += report["parquet_updates"]
            .as_u64()
            .context("Parquet updates")?;
        counts.4 += report["retired"].as_u64().context("retired drops")?;
        if report["more"] == false {
            finished = true;
            break;
        }
    }
    assert!(finished, "bounded passes did not reach the selected head");
    assert_eq!(counts, (2, 1, 1, 1, 2));
    assert_eq!(repair(&storage, 32).await?["examined"], 0);
    let ledger = MetastoreLedger::new(storage.clone())?;
    let state = ledger.replay().await?;
    assert_eq!(state.table_securables.len(), 2);
    for table_id in [&old.id, &delta.id] {
        assert!(
            state
                .table_securables
                .get(table_id)
                .is_some_and(|record| record.retired)
        );
    }
    assert!(!state.table_securables.contains_key(&replacement.id));
    assert!(state.grants.is_empty());
    assert_eq!(ledger.load_events().await?.len(), 2);

    let other = ScopedStorage::new(backend, "acme", "other-ws")?;
    prepare(&other).await?;
    assert_eq!(repair(&other, 32).await?["retired"], 0);
    assert!(MetastoreLedger::new(other)?.load_events().await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn maintenance_rejects_control_and_metastore_roots() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), "acme", "ws")?;
    let key = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [7_u8; 32]);
    let config = Config {
        catalog_control_v1_root: Some(arco_api::config::ControlV1CatalogRootConfig {
            tenant_id: "acme".into(),
            workspace_id: "ws".into(),
        }),
        catalog_control_v1_cursor_key: Some(arco_api::config::ControlV1CursorKeyConfig::new(key)),
        ..Config::default()
    };
    let mode = Mode::ReconcileTableSecurables { max_events: 32 };
    let metastore = ScopedStorage::new_metastore_scoped(
        backend,
        &ControlPlaneScope::new("acme", "ws", "explicit")?,
    )?;
    for target in [&storage, &metastore] {
        let refused = run_scoped(
            target,
            &config.catalog_authority_bindings()?,
            "operator",
            mode,
            None,
        )
        .await;
        assert!(matches!(
            refused
                .err()
                .and_then(|err| err.downcast::<CatalogError>().ok()),
            Some(CatalogError::UnsupportedOperation { .. })
        ));
    }
    Ok(())
}

#[tokio::test]
async fn maintenance_stops_at_a_missing_selected_event() -> Result<()> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
    let writer = prepare(&storage).await?;
    let table = register(&writer, "orders", "parquet").await?;
    authority(&storage)
        .reconcile_table_securable(selected_event(&storage).await?)
        .await?;
    repair(&storage, 32).await?;
    let cursor = storage.get_raw(CURSOR).await?;
    writer
        .drop_table("sales", "orders", WriteOptions::default())
        .await?;
    let manifest = Tier1Writer::new(storage.clone()).read_manifest().await?;
    let id = manifest
        .catalog
        .watermark_event_id
        .context("drop watermark")?;
    let path = LedgerKey::event(CatalogDomain::Catalog, &id);
    let bytes = storage.get_raw(path.as_ref()).await?;
    storage.delete(path.as_ref()).await?;
    let error = repair(&storage, 32)
        .await
        .err()
        .context("selected bytes are missing")?;
    assert!(matches!(
        error.downcast_ref::<CatalogError>(),
        Some(CatalogError::InvariantViolation { .. })
    ));
    assert!(error.to_string().contains("selected event"));
    assert_eq!(storage.get_raw(CURSOR).await?, cursor);
    let ledger = MetastoreLedger::new(storage.clone())?;
    let before = ledger.latest_watermark().await?;
    assert!(
        ledger
            .replay()
            .await?
            .table_securables
            .get(&table.id)
            .is_some_and(|record| !record.retired)
    );

    storage
        .put_raw(path.as_ref(), bytes, WritePrecondition::DoesNotExist)
        .await?;
    assert_eq!(repair(&storage, 32).await?["retired"], 1);
    let after = ledger.latest_watermark().await?;
    assert_ne!(before, after);
    assert!(
        ledger
            .replay()
            .await?
            .table_securables
            .get(&table.id)
            .is_some_and(|record| record.retired)
    );
    assert_eq!(repair(&storage, 32).await?["examined"], 0);
    assert_eq!(ledger.latest_watermark().await?, after);
    Ok(())
}

#[tokio::test]
async fn maintenance_refuses_generic_table_collisions_before_retiring() -> Result<()> {
    for lifecycle_state in [
        LifecycleState::Active,
        LifecycleState::Disabled,
        LifecycleState::Deleted,
    ] {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
        let writer = prepare(&storage).await?;
        let table = register(&writer, "orders", "parquet").await?;
        repair(&storage, 32).await?;
        let cursor = storage.get_raw(CURSOR).await?;
        append_fixture(
            &storage,
            MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
                object_id: table.id,
                object_type: "Table".into(),
                qualified_name: "default.sales.orders".into(),
                owner: "operator".into(),
                lifecycle_state,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
        )
        .await?;
        writer
            .drop_table("sales", "orders", WriteOptions::default())
            .await?;

        let error = repair(&storage, 32)
            .await
            .err()
            .context("generic TABLE overlap must block")?;
        assert!(matches!(
            error.downcast_ref::<CatalogError>(),
            Some(CatalogError::PreconditionFailed { message }) if message.contains("requires migration")
        ));
        assert_eq!(storage.get_raw(CURSOR).await?, cursor);
        let ledger = MetastoreLedger::new(storage)?;
        assert_eq!(ledger.load_events().await?.len(), 1);
        assert!(ledger.replay().await?.table_securables.is_empty());
    }
    Ok(())
}

async fn checkpoint_draft_cursors(storage: &ScopedStorage) -> Result<Vec<u8>> {
    let manifest = Tier1Writer::new(storage.clone())
        .read_manifest()
        .await?
        .catalog;
    let drop = manifest.watermark_event_id.context("drop witness")?;
    let path = LedgerKey::event(CatalogDomain::Catalog, &drop);
    let bytes = storage.get_raw(path.as_ref()).await?;
    let prior = serde_json::to_vec(&json!({
        "scope": storage.scope().prefix(),
        "snapshot_version": manifest.snapshot_version,
        "manifest_id": manifest.manifest_id,
        "witness": {"eventId": drop, "eventSha256": format!("sha256:{:x}", Sha256::digest(&bytes))}
    }))?;
    for path in PRIOR_CURSORS {
        storage
            .put_raw(path, prior.clone().into(), WritePrecondition::DoesNotExist)
            .await?;
    }

    Ok(prior)
}

#[tokio::test]
async fn prior_cursor_cannot_turn_unpublished_history_into_an_idle_replay() -> Result<()> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
    let writer = initialize(&storage).await?;
    let pointer = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let genesis = storage.get_raw(&pointer).await?;
    writer
        .create_namespace("sales", None, WriteOptions::default())
        .await?;
    register(&writer, "orders", "parquet").await?;
    writer
        .drop_table("sales", "orders", WriteOptions::default())
        .await?;
    let prior = checkpoint_draft_cursors(&storage).await?;
    storage
        .put_raw(&pointer, genesis, WritePrecondition::None)
        .await?;

    let error = repair(&storage, 32)
        .await
        .err()
        .context("prior cursor requires replay")?;
    assert!(
        error
            .to_string()
            .contains("table_securable_history_unavailable")
    );
    assert!(storage.head_raw(CURSOR).await?.is_none());
    assert!(
        MetastoreLedger::new(storage.clone())?
            .load_events()
            .await?
            .is_empty()
    );
    for path in PRIOR_CURSORS {
        assert_eq!(storage.get_raw(path).await?.as_ref(), prior.as_slice());
    }
    Ok(())
}

#[tokio::test]
async fn previous_cursor_versions_are_preserved_and_skipped_drop_is_replayed() -> Result<()> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
    let writer = prepare(&storage).await?;
    let table = register(&writer, "orders", "parquet").await?;
    let create = selected_event(&storage).await?;
    writer
        .drop_table("sales", "orders", WriteOptions::default())
        .await?;

    // Both draft versions could acknowledge this drop without a tombstone.
    let prior = checkpoint_draft_cursors(&storage).await?;

    let catalog = authority(&storage);
    catalog.reconcile_table_securable(create).await?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    assert!(
        ledger
            .replay()
            .await?
            .table_securables
            .get(&table.id)
            .is_some_and(|record| !record.retired)
    );

    assert_eq!(repair(&storage, 32).await?["retired"], 1);
    catalog.reconcile_table_securable(create).await?;
    assert!(
        ledger
            .replay()
            .await?
            .table_securables
            .get(&table.id)
            .is_some_and(|record| record.retired)
    );
    assert_eq!(ledger.load_events().await?.len(), 2);
    assert_eq!(repair(&storage, 32).await?["examined"], 0);
    for path in PRIOR_CURSORS {
        assert_eq!(storage.get_raw(path).await?.as_ref(), prior.as_slice());
    }
    Ok(())
}

#[tokio::test]
async fn catalog_cascade_retires_v1_drops_and_consumes_only_neutral_v2_to_v4_records() -> Result<()>
{
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
    prepare(&storage).await?;
    let catalog = authority(&storage);
    catalog
        .create_catalog_with_metadata("project", None, None, None, WriteOptions::default())
        .await?;
    catalog
        .create_schema_with_metadata(
            "project",
            "sales",
            None,
            None,
            None,
            WriteOptions::default(),
        )
        .await?;
    let mut table_ids = Vec::new();
    for name in ["a", "b"] {
        let table = catalog
            .register_table(
                "project",
                "sales",
                RegisterTableInSchemaRequest {
                    name: name.into(),
                    description: None,
                    location: None,
                    format: Some("parquet".into()),
                    table_type: None,
                    properties: None,
                    columns: Vec::new(),
                },
                WriteOptions::default(),
            )
            .await?;
        catalog
            .reconcile_table_securable(selected_event(&storage).await?)
            .await?;
        table_ids.push(table.id);
    }
    catalog
        .patch_catalog(
            "project",
            CatalogPatch {
                description: Some(Some("v3 metadata update".into())),
                ..CatalogPatch::default()
            },
            WriteOptions::default(),
        )
        .await?;
    catalog
        .patch_catalog(
            "project",
            CatalogPatch {
                new_name: Some("renamed".into()),
                ..CatalogPatch::default()
            },
            WriteOptions::default(),
        )
        .await?;
    catalog
        .patch_schema(
            "renamed",
            "sales",
            SchemaPatch {
                new_name: Some("north".into()),
                ..SchemaPatch::default()
            },
            WriteOptions::default(),
        )
        .await?;
    assert_eq!(repair(&storage, 32).await?["deferred_registrations"], 2);
    let ledger = MetastoreLedger::new(storage.clone())?;
    assert_eq!(ledger.load_events().await?.len(), 2);

    catalog
        .delete_catalog("renamed", true, WriteOptions::default())
        .await?;
    for expected in [1, 1, 0, 0] {
        let report = repair(&storage, 1).await?;
        assert_eq!(report["examined"], 1);
        assert_eq!(report["retired"], expected);
    }
    assert_eq!(repair(&storage, 32).await?["examined"], 0);
    let state = ledger.replay().await?;
    assert!(table_ids.iter().all(|id| {
        state
            .table_securables
            .get(id)
            .is_some_and(|record| record.retired)
    }));
    assert_eq!(ledger.load_events().await?.len(), 4);
    Ok(())
}

// The original v1 TableRecord has no owner, table type, or properties fields.
fn historical_v1_registration(namespace_id: &str, table_id: &str) -> serde_json::Value {
    json!({
        "kind": "table_registered",
        "table": {
            "id": table_id, "namespace_id": namespace_id, "name": "legacy",
            "description": null, "location": null, "format": "parquet",
            "created_at": 1, "updated_at": 1
        },
        "columns": [{
            "id": "01924a7c-8d9f-7000-8000-0000000000cc",
            "table_id": table_id, "name": "amount", "data_type": "INT",
            "is_nullable": false, "ordinal": 0, "description": null
        }]
    })
}

async fn select_fixture_event(
    storage: &ScopedStorage,
    version: u32,
    payload: &serde_json::Value,
) -> Result<EventId> {
    let tier1 = Tier1Writer::new(storage.clone());
    let guard = tier1
        .acquire_lock(std::time::Duration::from_secs(30), 1)
        .await?;
    let event_id = EventId::generate_after(Some(selected_event(storage).await?))?;
    let path = LedgerKey::event(CatalogDomain::Catalog, &event_id.to_string());
    let bytes = serde_json::to_vec(&json!({
        "event_type": "catalog.ddl",
        "event_version": version,
        "idempotency_key": "historical-fixture",
        "occurred_at": "2026-12-21T00:00:00Z",
        "source": "fixture",
        "trace_id": null,
        "sequence_position": null,
        "payload": payload
    }))?;
    storage
        .put_raw(path.as_ref(), bytes.into(), WritePrecondition::DoesNotExist)
        .await?;
    Tier1Compactor::new(storage.clone())
        .sync_compact(
            "catalog",
            vec![path.as_ref().to_owned()],
            guard.fencing_token().sequence(),
        )
        .await?;
    guard.release().await?;
    Ok(event_id)
}

#[tokio::test]
async fn historical_v1_registration_and_drop_remain_deliverable() -> Result<()> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
    let writer = prepare(&storage).await?;
    let catalog = authority(&storage);
    let namespace = catalog
        .get_schema("default", "sales")
        .await?
        .context("schema")?;
    let table_id = "01924a7c-8d9f-7000-8000-0000000000aa";
    let event = select_fixture_event(
        &storage,
        1,
        &historical_v1_registration(&namespace.id, table_id),
    )
    .await?;
    assert_eq!(repair(&storage, 32).await?["deferred_registrations"], 1);
    let ledger = MetastoreLedger::new(storage.clone())?;
    assert!(ledger.load_events().await?.is_empty());

    catalog.reconcile_table_securable(event).await?;
    writer
        .drop_table("sales", "legacy", WriteOptions::default())
        .await?;
    assert_eq!(repair(&storage, 32).await?["retired"], 1);
    assert!(
        ledger
            .replay()
            .await?
            .table_securables
            .get(table_id)
            .is_some_and(|record| record.retired)
    );
    Ok(())
}

#[tokio::test]
async fn maintenance_refuses_a_selected_compound_extension_without_moving_cursor() -> Result<()> {
    for version in [1, 2] {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "ws")?;
        prepare(&storage).await?;
        repair(&storage, 32).await?;
        let before = storage.get_raw(CURSOR).await?;
        let payload = if version == 1 {
            let namespace = authority(&storage)
                .get_schema("default", "sales")
                .await?
                .context("schema")?;
            let mut payload =
                historical_v1_registration(&namespace.id, "01924a7c-8d9f-7000-8000-0000000000aa");
            let column = payload
                .pointer_mut("/columns/0")
                .and_then(serde_json::Value::as_object_mut)
                .context("column fixture")?;
            column.insert(
                "table_drops".into(),
                json!(["01924a7c-8d9f-7000-8000-0000000000ff"]),
            );
            payload
        } else {
            json!({
                "kind": "catalog_created",
                "catalog": {
                    "id": "01924a7c-8d9f-7000-8000-0000000000de",
                    "name": "extension",
                    "created_at": 1,
                    "updated_at": 1,
                    "table_drops": ["01924a7c-8d9f-7000-8000-0000000000ff"]
                }
            })
        };
        select_fixture_event(&storage, version, &payload).await?;

        let error = repair(&storage, 32)
            .await
            .err()
            .context("compound event must block")?;
        assert!(
            error
                .to_string()
                .contains("unsupported selected DDL fields or values")
        );
        assert_eq!(storage.get_raw(CURSOR).await?, before);
        assert!(
            MetastoreLedger::new(storage)?
                .load_events()
                .await?
                .is_empty()
        );
    }
    Ok(())
}
