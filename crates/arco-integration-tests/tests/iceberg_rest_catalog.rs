//! Iceberg REST catalog integration tests using the iceberg-rust client.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::unwrap_used
)]

use std::collections::HashMap;
use std::future::IntoFuture;
use std::sync::Arc;

use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::write_options::WriteOptions;
use arco_catalog::{CatalogWriter, RegisterTableRequest, Tier1Compactor};
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_iceberg::context::IcebergRequestContext;
use arco_iceberg::pointer::IcebergTablePointer;
use arco_iceberg::router::iceberg_router;
use arco_iceberg::state::IcebergState;
use arco_iceberg::types::{
    PartitionSpec, Schema, SchemaField, SortOrder, TableMetadata, TableUuid,
};
use bytes::Bytes;
use iceberg::io::MemoryStorageFactory;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

async fn seed_iceberg_table(state: &IcebergState, namespace: &str, table: &str) -> String {
    let storage = ScopedStorage::new(Arc::clone(&state.storage), "acme", "analytics")
        .expect("scoped storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
    writer.initialize().await.expect("init");
    writer
        .create_namespace(namespace, None, WriteOptions::default())
        .await
        .expect("create namespace");

    let table_name = table.to_string();
    let location =
        format!("memory://localhost/tenant=acme/workspace=analytics/warehouse/{table_name}");
    let table_record = writer
        .register_table(
            RegisterTableRequest {
                namespace: namespace.to_string(),
                name: table_name.clone(),
                description: None,
                location: Some(location.clone()),
                format: Some("iceberg".to_string()),
                columns: vec![],
            },
            WriteOptions::default(),
        )
        .await
        .expect("register table");

    let table_uuid = uuid::Uuid::parse_str(&table_record.id).expect("table uuid");
    let metadata_location = format!("{location}/metadata/00000.metadata.json");
    let pointer = IcebergTablePointer::new(table_uuid, metadata_location);
    let pointer_path = IcebergTablePointer::storage_path(&table_uuid);
    let pointer_bytes = serde_json::to_vec(&pointer).expect("serialize pointer");
    storage
        .put_raw(
            &pointer_path,
            Bytes::from(pointer_bytes),
            WritePrecondition::None,
        )
        .await
        .expect("put pointer");

    let metadata = TableMetadata {
        extra: serde_json::Map::new(),
        format_version: 2,
        table_uuid: TableUuid::new(table_uuid),
        location,
        last_sequence_number: 0,
        last_updated_ms: 1_234_567_890_000,
        last_column_id: 1,
        current_schema_id: 0,
        schemas: vec![Schema {
            extra: serde_json::Map::new(),
            schema_id: 0,
            schema_type: "struct".to_string(),
            fields: vec![SchemaField {
                extra: serde_json::Map::new(),
                id: 1,
                name: "id".to_string(),
                required: false,
                field_type: serde_json::Value::String("string".to_string()),
            }],
        }],
        current_snapshot_id: None,
        snapshots: vec![],
        snapshot_log: vec![],
        metadata_log: vec![],
        properties: HashMap::new(),
        default_spec_id: 0,
        partition_specs: vec![PartitionSpec {
            extra: serde_json::Map::new(),
            spec_id: 0,
            fields: vec![],
        }],
        last_partition_id: 0,
        refs: HashMap::new(),
        default_sort_order_id: 0,
        sort_orders: vec![SortOrder {
            extra: serde_json::Map::new(),
            order_id: 0,
            fields: vec![],
        }],
    };
    let metadata_bytes = serde_json::to_vec(&metadata).expect("serialize metadata");
    storage
        .put_raw(
            &format!("warehouse/{table_name}/metadata/00000.metadata.json"),
            Bytes::from(metadata_bytes),
            WritePrecondition::None,
        )
        .await
        .expect("put metadata");
    table_record.id
}

fn fixture_context(table_id: &str) -> IcebergRequestContext {
    const PRINCIPAL: &str = "iceberg-roundtrip";
    let rows = [
        ("default", "CATALOG", Privilege::UseCatalog),
        ("default.sales", "SCHEMA", Privilege::UseSchema),
        (table_id, "TABLE", Privilege::Select),
    ]
    .into_iter()
    .map(|(id, kind, privilege)| CompiledPermissionRow {
        principal_id: PRINCIPAL.to_string(),
        object_id: id.to_string(),
        object_type: kind.to_string(),
        privilege,
        source: "grant".to_string(),
        source_grant_id: None,
        source_principal_id: PRINCIPAL.to_string(),
        source_object_id: id.to_string(),
        inheritance_path: id.to_string(),
        grant_option: false,
        group_snapshot_version: "fixture".to_string(),
    })
    .collect();
    IcebergRequestContext {
        tenant: "acme".to_string(),
        workspace: "analytics".to_string(),
        user_id: Some(PRINCIPAL.to_string()),
        permissions: Some(Arc::new(CompiledPermissionSet::new(
            "fixture", "fixture", true, rows,
        ))),
        request_id: "iceberg-roundtrip".to_string(),
        idempotency_key: None,
    }
}

#[tokio::test]
async fn test_rest_catalog_roundtrip() {
    let storage: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let state = IcebergState::new(Arc::clone(&storage));
    let table_id = seed_iceberg_table(&state, "sales", "orders").await;

    // The loopback fixture supplies the identity at the router's trusted boundary.
    let app = axum::Router::new()
        .nest("/iceberg", iceberg_router(state))
        .layer(axum::Extension(fixture_context(&table_id)));
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(listener) => listener,
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            eprintln!("skipping iceberg REST roundtrip (bind not permitted): {e}");
            return;
        }
        Err(e) => panic!("bind: {e}"),
    };
    let addr = listener.local_addr().expect("addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = shutdown_rx.await;
    });
    let server_handle = tokio::spawn(server.into_future());

    let props = HashMap::from([
        (
            REST_CATALOG_PROP_URI.to_string(),
            format!("http://{addr}/iceberg"),
        ),
        (
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            "memory://localhost".to_string(),
        ),
    ]);
    // Since iceberg 0.9 the REST client builds a FileIO for every loaded table
    // and needs a storage factory; the seeded table lives in memory storage.
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(MemoryStorageFactory))
        .load("arco", props)
        .await
        .expect("load REST catalog");

    let namespace = NamespaceIdent::from_strs(["sales"]).expect("namespace");
    let table_ident = TableIdent::new(namespace.clone(), "orders".to_string());

    let namespaces = catalog
        .list_namespaces(None)
        .await
        .expect("list namespaces");
    assert!(namespaces.contains(&namespace));

    let tables = catalog.list_tables(&namespace).await.expect("list tables");
    assert!(tables.contains(&table_ident));

    let table = catalog.load_table(&table_ident).await.expect("load table");
    assert_eq!(table.identifier(), &table_ident);

    let _ = shutdown_tx.send(());
    server_handle
        .await
        .expect("server task")
        .expect("server shutdown");
}
