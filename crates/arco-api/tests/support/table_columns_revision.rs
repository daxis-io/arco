//! Interleave a committed writer with the mounted UC table GET after table resolution.

use super::*;
use arco_catalog::catalog_authority::AFTER_TABLE_RESOLVED;
use arco_catalog::{
    ArcoStateTxn, CatalogProjectionNotifier, ColumnDefinition, ControlCatalogAuthority,
    ControlMvpStateStore, ProjectionIntentV1, RegisterTableInSchemaRequest, ScanRequest,
    StateScope, TxnOptions, WriteOptions,
};
use std::cell::Cell;
use tokio::sync::oneshot;

const URI: &str = "/api/2.1/unity-catalog/tables/default.sales.orders";

struct Quiet;
impl CatalogProjectionNotifier for Quiet {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

fn expected(comment: &str) -> Value {
    json!({
        "name":"orders", "catalog_name":"default", "schema_name":"sales",
        "full_name":"default.sales.orders", "comment":comment, "properties":{"owner":"sales"},
        "table_type":"EXTERNAL", "data_source_format":"DELTA", "storage_location":"s3://warehouse/orders",
        "columns":[
            {"name":"z_id","position":0,"type_text":"BIGINT","type_name":"BIGINT","nullable":false},
            {"name":"amount","position":1,"type_text":"DOUBLE","type_name":"DOUBLE","nullable":true,"comment":comment}
        ]
    })
}

// TablePatch preserves columns. Commit both descriptions to the existing object rows
// in one storage transaction, retaining their IDs, keys, ordinals and name indexes.
async fn change_comments(
    store: &ControlMvpStateStore,
    table_id: &str,
    column_id: &str,
) -> Result<()> {
    let mut txn = store.begin_control_txn(TxnOptions::default()).await?;
    let objects = txn.scan(ScanRequest::new([1])).await?; // catalog object key tag
    assert!(objects.continuation().is_none());
    let mut changed = Vec::new();
    for row in objects.entries() {
        let mut record: Value = serde_json::from_slice(row.value().bytes())?;
        let id = record
            .get("id")
            .and_then(Value::as_str)
            .context("catalog object ID")?;
        if id == table_id || id == column_id {
            changed.push(id.to_owned());
            let description = record
                .get_mut("description")
                .context("existing description")?;
            assert_eq!(*description, "original");
            *description = json!("revised");
            txn.put(row.key(), serde_json::to_vec(&record)?.into())
                .await?;
        }
    }
    assert_eq!(changed, [table_id, column_id]);
    txn.commit().await?;
    Ok(())
}

async fn get(router: Router) -> Result<(StatusCode, Value)> {
    let (status, headers, body) = call_request(router, request(Method::GET, URI, None)?).await?;
    assert_no_internal_state_token(&headers, &body);
    Ok((status, serde_json::from_slice(&body)?))
}

async fn interleave(drop_table: bool) -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    arco_test_utils::seed_metastore_admin(&storage, PILOT_ADMIN).await;
    let scope = StateScope::new(TENANT, WORKSPACE, "catalog");
    let store = ControlMvpStateStore::new(storage.clone(), scope.clone())?;
    let writer =
        ControlCatalogAuthority::new(storage, scope)?.with_projection_notifier(Arc::new(Quiet));
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await?;
    writer
        .create_schema("default", "sales", None, WriteOptions::default())
        .await?;
    let table = writer
        .register_table_in_schema(
            "default",
            "sales",
            RegisterTableInSchemaRequest {
                name: "orders".into(),
                description: Some("original".into()),
                format: Some("delta".into()),
                table_type: Some("EXTERNAL".into()),
                location: Some("s3://warehouse/orders".into()),
                properties: Some([("owner".into(), "sales".into())].into()),
                columns: vec![
                    ColumnDefinition {
                        name: "z_id".into(),
                        data_type: "BIGINT".into(),
                        ordinal: 0,
                        is_nullable: false,
                        description: None,
                    },
                    ColumnDefinition {
                        name: "amount".into(),
                        data_type: "DOUBLE".into(),
                        ordinal: 1,
                        is_nullable: true,
                        description: Some("original".into()),
                    },
                ],
            },
            WriteOptions::default(),
        )
        .await?;
    let mut config = pilot_config();
    config.unity_catalog.enabled = true;
    let router = Server::with_storage_backend(config, backend).test_router();
    let (resolved, captured) = oneshot::channel();
    let (resume, wait) = oneshot::channel();
    let read = AFTER_TABLE_RESOLVED.scope(Cell::new(Some((resolved, wait))), get(router.clone()));
    let write = async {
        assert_eq!(captured.await?, table.id);
        if drop_table {
            writer
                .drop_table("default", "sales", "orders", WriteOptions::default())
                .await?;
        } else {
            let columns = writer.get_columns(&table.id).await?;
            let amount = columns
                .iter()
                .find(|column| column.name == "amount")
                .context("amount column")?;
            change_comments(&store, &table.id, &amount.id).await?;
        }
        resume.send(()).expect("request is paused");
        Ok(())
    };
    let (in_flight, ()) = tokio::try_join!(read, write)?;
    let next = get(router).await?;
    if drop_table {
        assert_eq!(
            next,
            (
                StatusCode::NOT_FOUND,
                json!({"error":{"error_code":"NOT_FOUND","message":"table not found: default.sales.orders"}})
            )
        );
    } else {
        assert_eq!(next, (StatusCode::OK, expected("revised")));
    }
    assert_eq!(in_flight, (StatusCode::OK, expected("original")));
    Ok(())
}

#[tokio::test]
async fn mounted_get_keeps_original_columns_across_metadata_commit() -> Result<()> {
    Box::pin(interleave(false)).await
}

#[tokio::test]
async fn mounted_get_keeps_original_columns_across_drop() -> Result<()> {
    Box::pin(interleave(true)).await
}
