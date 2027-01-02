//! The stable IDs that grants on a catalog or schema use.

use arco_catalog::CatalogReader;
use arco_core::ScopedStorage;

/// The IDs of the catalog `catalog` and of its schema `schema`, which must exist.
pub async fn catalog_and_schema(
    storage: &ScopedStorage,
    catalog: &str,
    schema: &str,
) -> (String, String) {
    let path = CatalogReader::new(storage.clone())
        .resolve_path(catalog, Some(schema))
        .await
        .expect("read the fixture catalog");
    (
        path.catalog_id().expect("fixture catalog").to_string(),
        path.schema_id().expect("fixture schema").to_string(),
    )
}
