use super::{Result, TENANT};
use arco_catalog::{Catalog, ControlCatalogAuthority, WriteOptions};
use serde_json::{Value, json};

pub fn catalog_value(catalog: &Catalog) -> Value {
    json!({
        "id": catalog.id, "name": catalog.name, "description": catalog.description,
        "created_at": catalog.created_at, "updated_at": catalog.updated_at,
        "properties": catalog.properties, "storage_root": catalog.storage_root,
        "owner_principal_id": catalog.owner_principal_id
    })
}

pub async fn keyed_create(
    authority: &ControlCatalogAuthority,
    key: &str,
    name: &str,
    description: &str,
) -> Result<Value> {
    let opts = WriteOptions::with_idempotency(key)
        .with_actor(format!("api:{TENANT}"))
        .with_request_id(ulid::Ulid::new().to_string());
    let result = authority
        .create_catalog(name, Some(description), opts)
        .await?;
    Ok(catalog_value(&result))
}
