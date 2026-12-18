//! Loopback-only Arco fixture for the Lakekeeper loadTable spike.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arco_api::config::{IcebergApiConfig, JwtConfig, Posture, StorageConfig};
use arco_api::{config::Config, server::Server};
use arco_catalog::{CatalogWriter, RegisterTableRequest, Tier1Compactor, WriteOptions};
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_iceberg::IcebergTablePointer;
use jsonwebtoken::{EncodingKey, Header};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use uuid::Uuid;

const TENANT: &str = "spike";
const WORKSPACE: &str = "analytics";

async fn seed_table(
    writer: &CatalogWriter,
    storage: &ScopedStorage,
    name: &str,
) -> anyhow::Result<Value> {
    let location = format!("tenant={TENANT}/workspace={WORKSPACE}/warehouse/{name}");
    let table = writer
        .register_table(
            RegisterTableRequest {
                namespace: "sales".into(),
                name: name.into(),
                description: None,
                location: Some(location.clone()),
                format: Some("iceberg".into()),
                columns: vec![],
            },
            WriteOptions::default(),
        )
        .await?;
    let table_uuid = Uuid::parse_str(&table.id)?;
    let metadata_path = format!("warehouse/{name}/metadata/00000.metadata.json");
    let metadata_location = format!("tenant={TENANT}/workspace={WORKSPACE}/{metadata_path}");
    let metadata = json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"spike": name},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    });
    storage
        .put(
            &metadata_path,
            serde_json::to_vec(&metadata)?.into(),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let pointer = IcebergTablePointer::new(table_uuid, metadata_location.clone());
    storage
        .put(
            &IcebergTablePointer::storage_path(&table_uuid),
            serde_json::to_vec(&pointer)?.into(),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    Ok(json!({
        "name": name,
        "table_uuid": table_uuid,
        "metadata_location": metadata_location,
    }))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let ready = std::env::args_os()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("missing readiness file path"))?;
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE)?;
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    writer.initialize().await?;
    writer
        .create_namespace("sales", None, WriteOptions::default())
        .await?;
    let tables = [
        seed_table(&writer, &storage, "orders").await?,
        seed_table(&writer, &storage, "returns").await?,
    ];

    let secret = Uuid::new_v4().to_string();
    let wrong_secret = Uuid::new_v4().to_string();
    let issuer = "https://lakekeeper-spike.invalid";
    let audience = "arco-spike";
    let claims = json!({
        "tenant": TENANT, "workspace": WORKSPACE, "sub": "synthetic-reader",
        "iss": issuer, "aud": audience,
        "exp": SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 3600,
    });
    let sign = |key: &str| {
        jsonwebtoken::encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(key.as_bytes()),
        )
    };
    let token = sign(&secret)?;
    let wrong_signature_token = sign(&wrong_secret)?;
    let config = Config {
        debug: false,
        posture: Posture::Private,
        storage: StorageConfig {
            bucket: Some("synthetic".into()),
            managed_delta_root: None,
        },
        jwt: JwtConfig {
            hs256_secret: Some(secret.into()),
            issuer: Some(issuer.into()),
            audience: Some(audience.into()),
            ..Default::default()
        },
        iceberg: IcebergApiConfig {
            enabled: true,
            allow_write: false,
            enable_credential_vending: false,
            ..Default::default()
        },
        ..Default::default()
    };

    let router = Server::with_storage_backend(config, backend).test_router();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let record = json!({
        "address": listener.local_addr()?.to_string(),
        "token": token,
        "wrong_signature_token": wrong_signature_token,
        "tables": tables,
    });
    let ready = std::path::PathBuf::from(ready);
    let pending = ready.with_extension("pending");
    std::fs::write(&pending, serde_json::to_vec(&record)?)?;
    std::fs::rename(pending, ready)?;
    axum::serve(listener, router).await?;
    Ok(())
}
