//! Catalog identity is independent of names, positions and file-format IDs.

use arco_catalog::Column;
use arco_catalog::column_identity::validate_catalog_columns;

fn column(id: &str, name: &str, ordinal: i32) -> Column {
    Column {
        id: id.into(),
        table_id: "jobs".into(),
        name: name.into(),
        data_type: "long".into(),
        is_nullable: false,
        ordinal,
        description: None,
    }
}

const FIRST: &str = "01900000-0000-7000-8000-00000000000a";
const SECOND: &str = "01900000-0000-7000-8000-00000000000b";

#[test]
fn names_and_ordinals_need_not_be_unique() {
    let records = [column(FIRST, "cost", 5), column(SECOND, "cost", 5)];
    assert!(validate_catalog_columns("jobs", &records).is_ok());
    assert!(validate_catalog_columns("jobs", &[]).is_ok());
}

#[test]
fn refuses_broken_catalog_sets() {
    let original = column(FIRST, "revenue", 0);
    for other in [
        column("", "cost", 1),
        column("malformed", "cost", 1),
        column("01900000-0000-4000-8000-00000000000b", "cost", 1),
        column(&SECOND.to_uppercase(), "cost", 1),
        column(&SECOND.replace('-', ""), "cost", 1),
        column(FIRST, "cost", 1),
        column(SECOND, " ", 1),
        Column {
            data_type: String::new(),
            ..column(SECOND, "cost", 1)
        },
        Column {
            table_id: "other".into(),
            ..column(SECOND, "cost", 1)
        },
    ] {
        assert!(validate_catalog_columns("jobs", &[original.clone(), other]).is_err());
    }
    assert!(validate_catalog_columns("", &[]).is_err());
}

#[tokio::test]
async fn rename_preserves_column_ids_and_reregistration_replaces_them()
-> Result<(), Box<dyn std::error::Error>> {
    use arco_catalog::{
        CatalogReader, CatalogWriter, ColumnDefinition, RegisterTableRequest, Tier1Compactor,
        WriteOptions,
    };
    use arco_core::{ScopedStorage, storage::MemoryBackend};
    use std::sync::Arc;

    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "acme", "sales")?;
    let reader = CatalogReader::new(storage.clone());
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage)));
    writer.initialize().await?;
    writer
        .create_namespace("analytics", None, WriteOptions::default())
        .await?;
    let register = async |name: &str| {
        writer
            .register_table(
                RegisterTableRequest {
                    namespace: "analytics".into(),
                    name: name.into(),
                    description: None,
                    location: Some("s3://bucket/orders".into()),
                    format: Some("parquet".into()),
                    columns: vec![ColumnDefinition {
                        name: "cost".into(),
                        data_type: "long".into(),
                        is_nullable: false,
                        ordinal: 1,
                        description: None,
                    }],
                },
                WriteOptions::default(),
            )
            .await
    };
    let column_id = async |id: &str| -> Result<String, Box<dyn std::error::Error>> {
        let (_, columns) = reader
            .get_table_with_columns_by_id(id)
            .await?
            .ok_or("missing table")?;
        validate_catalog_columns(id, &columns)?;
        Ok(columns.first().ok_or("missing column")?.id.clone())
    };
    let table = register("orders").await?;
    let original = column_id(&table.id).await?;
    let renamed = writer
        .rename_table(
            "analytics",
            "orders",
            "analytics",
            "sales",
            WriteOptions::default(),
        )
        .await?;
    assert_eq!(table.id, renamed.id);
    assert_eq!(column_id(&renamed.id).await?, original);
    writer
        .drop_table("analytics", "sales", WriteOptions::default())
        .await?;
    let replacement = register("sales").await?;
    assert_ne!(table.id, replacement.id);
    assert_ne!(column_id(&replacement.id).await?, original);
    Ok(())
}
