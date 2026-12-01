//! Matched native table-page storage work over two synthetic catalog sizes.

use super::*;
use arco_catalog::manifest::{CatalogDomainManifest, DomainManifestPointer};
use arco_catalog::parquet_util::{
    CatalogRecord, ColumnRecord, NamespaceRecord, TableRecord, write_catalogs, write_columns,
    write_namespaces, write_tables,
};
use arco_catalog::{ArcoStateStore, ControlMvpStateStore, TxnOptions};
use arco_core::storage::WritePrecondition;
use arco_core::{CatalogDomain, CatalogPaths};
use sha2::{Digest, Sha256};

const PAGE_SIZE: usize = 100;
const COLUMN_NAMES: [&str; 3] = ["id", "description", "amount"];

#[tokio::test]
#[ignore = "synthetic 100-table and 10,000-table storage operation comparison"]
#[allow(
    clippy::print_stderr,
    reason = "Report matched storage counts for the standalone proof"
)]
async fn native_table_page_storage_cost() -> Result<()> {
    for (control, authority) in [(true, "control/v1"), (false, "legacy")] {
        for total in [100, 10_000] {
            let backend = Arc::new(CacheReadBackend::default());
            let (router, writer) = fixture(backend.clone(), control).await?;
            let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
            let catalog = writer
                .get_catalog("default")
                .await?
                .context("fixture catalog")?;
            let schema = writer
                .get_schema("default", "records")
                .await?
                .context("fixture schema")?;
            let state = rows(catalog.id, schema.id, total);
            if control {
                publish_control_page_fixture(&storage, &state).await?;
            } else {
                publish_legacy_page_fixture(&storage, &state).await?;
            }
            for pass in ["first", "repeat"] {
                let [reads, bytes, pointers] = measure(&backend);
                backend.start_trace();
                let page = read_page(&router, "limit=100").await?;
                let trace = backend.finish_trace();
                let [after_reads, after_bytes, after_pointers] = measure(&backend);
                assert_eq!(trace.values().sum::<usize>(), after_reads - reads);
                let tables = page["tables"].as_array().context("tables array")?;
                assert_eq!(tables.len(), PAGE_SIZE);
                assert_eq!(page["next_cursor"].is_string(), total > PAGE_SIZE);
                for (n, table) in tables.iter().enumerate() {
                    assert_eq!(table["id"], format!("table-{n:05}"));
                    assert_eq!(table["name"], format!("table_{n:05}"));
                    for (ordinal, column) in COLUMN_NAMES.iter().enumerate() {
                        assert_eq!(table["columns"][ordinal]["name"], *column);
                    }
                }
                let digest = hex::encode(Sha256::digest(serde_json::to_vec(tables)?));
                let operations = trace.into_iter().map(|((method, path), calls)| {
                    json!({"method": method, "path": path, "calls": calls})
                }).collect::<Vec<_>>();
                eprintln!(
                    "table_page_trace {}",
                    json!({"authority": authority, "catalog_tables": total, "pass": pass, "operations": operations})
                );
                eprintln!(
                    "table_page_cost {}",
                    json!({
                        "authority": authority, "catalog_tables": total, "page_tables": PAGE_SIZE,
                        "pass": pass, "read_requests": after_reads - reads,
                        "bytes": after_bytes - bytes, "pointers": after_pointers - pointers,
                        "tables_sha256": digest,
                    })
                );
            }
        }
    }
    Ok(())
}

fn measure(backend: &CacheReadBackend) -> [usize; 3] {
    [
        backend.reads.load(Ordering::Relaxed) + backend.heads.load(Ordering::Relaxed),
        backend.read_bytes.load(Ordering::Relaxed),
        backend.pointers.load(Ordering::Relaxed),
    ]
}

struct FixtureRows {
    catalog: CatalogRecord,
    schema: NamespaceRecord,
    tables: Vec<TableRecord>,
    columns: Vec<ColumnRecord>,
}

fn rows(catalog_id: String, schema_id: String, count: usize) -> FixtureRows {
    let timestamp = 1_700_000_000_000_i64;
    let mut state = FixtureRows {
        catalog: CatalogRecord {
            id: catalog_id.clone(),
            name: "default".into(),
            description: None,
            created_at: timestamp,
            updated_at: timestamp,
            properties_json: None,
            storage_root: None,
        },
        schema: NamespaceRecord {
            id: schema_id.clone(),
            catalog_id: Some(catalog_id),
            name: "records".into(),
            description: None,
            properties_json: None,
            storage_root: None,
            created_at: timestamp,
            updated_at: timestamp,
        },
        tables: Vec::with_capacity(count),
        columns: Vec::with_capacity(count * COLUMN_NAMES.len()),
    };
    for n in 0..count {
        let id = format!("table-{n:05}");
        for (column, ordinal) in COLUMN_NAMES.iter().zip(0_i32..) {
            state.columns.push(ColumnRecord {
                id: format!("{id}-column-{ordinal}"),
                table_id: id.clone(),
                name: (*column).into(),
                data_type: if ordinal == 1 { "STRING" } else { "BIGINT" }.into(),
                ordinal,
                is_nullable: ordinal != 0,
                description: None,
            });
        }
        state.tables.push(TableRecord {
            id,
            namespace_id: schema_id.clone(),
            name: format!("table_{n:05}"),
            description: None,
            location: Some(format!("warehouse/table_{n:05}")),
            format: Some("parquet".into()),
            table_type: None,
            properties_json: None,
            created_at: timestamp,
            updated_at: timestamp,
        });
    }
    state
}

async fn publish_legacy_page_fixture(storage: &ScopedStorage, state: &FixtureRows) -> Result<()> {
    let domain = CatalogDomain::Catalog;
    let version = 1000;
    let files = [
        (
            "catalogs.parquet",
            write_catalogs(std::slice::from_ref(&state.catalog))?,
        ),
        (
            "namespaces.parquet",
            write_namespaces(std::slice::from_ref(&state.schema))?,
        ),
        ("tables.parquet", write_tables(&state.tables)?),
        ("columns.parquet", write_columns(&state.columns)?),
    ];
    for (file, bytes) in files {
        let path = CatalogPaths::snapshot_file(domain, version, file);
        storage
            .put_raw(&path, bytes, WritePrecondition::DoesNotExist)
            .await?;
    }
    let mut manifest = CatalogDomainManifest::new();
    manifest.manifest_id = format!("{version:020}");
    manifest.snapshot_version = version;
    manifest.snapshot_path = CatalogPaths::snapshot_dir(domain, version);
    let path =
        CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &manifest.manifest_id);
    storage
        .put_raw(
            &path,
            serde_json::to_vec(&manifest)?.into(),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let pointer = DomainManifestPointer {
        manifest_id: manifest.manifest_id,
        manifest_path: path,
        epoch: manifest.epoch,
        parent_pointer_hash: None,
        updated_at: manifest.updated_at,
    };
    let path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    storage
        .put_raw(
            &path,
            serde_json::to_vec(&pointer)?.into(),
            WritePrecondition::None,
        )
        .await?;
    Ok(())
}

async fn publish_control_page_fixture(storage: &ScopedStorage, state: &FixtureRows) -> Result<()> {
    let store = ControlMvpStateStore::new(
        storage.clone(),
        StateScope::new(TENANT, WORKSPACE, "catalog"),
    )?;
    // Use the real state-store writer to publish the fixture in bounded batches.
    // The small regression above exercises the public DDL path.
    const BATCH_TABLES: usize = 500;
    for (tables, columns) in state
        .tables
        .chunks(BATCH_TABLES)
        .zip(state.columns.chunks(BATCH_TABLES * COLUMN_NAMES.len()))
    {
        let mut txn = store.begin_txn(TxnOptions::default()).await?;
        for table in tables {
            let object = key([1, 3], &[&table.id]);
            txn.put(&object, serde_json::to_vec(&json!({
                "version": 1, "id": table.id, "schemaId": table.namespace_id, "name": table.name,
                "location": table.location, "format": table.format, "createdAt": table.created_at,
                "updatedAt": table.updated_at,
            }))?.into()).await?;
            let name = key([2, 3], &[&table.namespace_id, &table.name]);
            txn.put(&name, Bytes::copy_from_slice(table.id.as_bytes()))
                .await?;
        }
        for column in columns {
            let mut column_key = key([1, 4], &[&column.table_id]);
            column_key.extend_from_slice(&column.ordinal.to_be_bytes());
            column_key.extend_from_slice(column.id.as_bytes());
            column_key.extend_from_slice(&[0, 0]);
            txn.put(&column_key, serde_json::to_vec(&json!({
                "version": 1, "id": column.id, "tableId": column.table_id, "name": column.name,
                "dataType": column.data_type, "isNullable": column.is_nullable, "ordinal": column.ordinal,
            }))?.into()).await?;
        }
        txn.commit().await?;
    }
    Ok(())
}

// All synthetic IDs and names use ASCII without embedded zero bytes.
fn key(tag: [u8; 2], components: &[&str]) -> Vec<u8> {
    let mut key = tag.to_vec();
    for component in components {
        key.extend_from_slice(component.as_bytes());
        key.extend_from_slice(&[0, 0]);
    }
    key
}
