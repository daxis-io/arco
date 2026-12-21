use super::*;

use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::event_writer::EventWriter;
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_catalog::tier1_events::CatalogDdlEvent;
use arco_catalog::{
    CatalogAuthority, CatalogError, CatalogWriter, RegisterTableRequest, Table, TablePatch,
    Tier1Compactor, Tier1Writer, WriteOptions,
};
use arco_core::storage_keys::LedgerKey;
use arco_core::{CatalogDomain, MemoryBackend};
use std::sync::Arc;

async fn prepare(storage: &ScopedStorage) -> Result<CatalogWriter> {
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
    register(&writer, "delta_orders", "delta").await?;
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
        counts.4 += report["unenrolled_drops"]
            .as_u64()
            .context("unenrolled drops")?;
        assert_eq!(report["retired"], 0);
        if report["more"] == false {
            finished = true;
            break;
        }
    }
    assert!(finished, "bounded passes did not reach the selected head");
    assert_eq!(counts, (2, 1, 1, 1, 2));
    assert_eq!(repair(&storage, 32).await?["examined"], 0);
    let ledger = MetastoreLedger::new(storage.clone())?;
    assert!(ledger.replay().await?.table_securables.is_empty());
    assert!(ledger.load_events().await?.is_empty());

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
    let manifest = Tier1Writer::new(storage.clone()).read_manifest().await?;
    let registered = manifest
        .catalog
        .watermark_event_id
        .context("registration watermark")?
        .parse()?;
    CatalogAuthority::legacy_existing(
        storage.clone(),
        Arc::new(Tier1Compactor::new(storage.clone())),
    )
    .reconcile_table_securable(registered)
    .await?;
    repair(&storage, 32).await?;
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
        .put_raw(
            path.as_ref(),
            bytes,
            arco_core::WritePrecondition::DoesNotExist,
        )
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
