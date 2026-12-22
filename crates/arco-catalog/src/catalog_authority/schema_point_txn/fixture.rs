//! Qualification-only entry to the actual production interpreter, with no auth or commit.

use super::SchemaPointTxn;
use crate::catalog_authority::{
    CATALOG_KIND, CatalogRecordV1, SCHEMA_KIND, SchemaRecordV1, TABLE_KIND, TableRecordV1,
    create_schema, encode_json, name_index_key, object_key,
};
use crate::error::Result;
use bytes::Bytes;
use std::collections::BTreeMap;

/// Frozen schema fields for interpreter qualification; never a caller authorization.
pub struct SchemaCreateFixture<'a> {
    /// Frozen schema identifier.
    pub id: &'a str,
    /// Parent catalog name.
    pub catalog: &'a str,
    /// Schema name, using production validation.
    pub name: &'a str,
    /// Description.
    pub description: Option<String>,
    /// User properties.
    pub properties: Option<BTreeMap<String, String>>,
    /// Storage root.
    pub storage_root: Option<String>,
    /// Frozen occurrence time.
    pub occurred_at_ms: i64,
    /// Owner already resolved by the caller; this fixture does not authorize it.
    pub owner: Option<&'a str>,
}

/// Interprets production fields and returns the production response codec.
///
/// This fixture never authorizes, commits, emits a receipt or publishes an outbox.
/// Callers must discard the transaction after any error.
///
/// # Errors
/// Propagates production validation, format, point read and staged-write failures.
pub async fn interpret_schema_fixture(
    txn: &mut impl SchemaPointTxn,
    command: SchemaCreateFixture<'_>,
) -> Result<Bytes> {
    let response = create_schema(
        txn,
        command.id,
        command.catalog,
        command.name,
        command.description,
        command.properties,
        command.storage_root,
        command.occurred_at_ms,
        command.owner,
    )
    .await?;
    encode_json(&response, "schema fixture response")
}

/// Bulk fixture rows using production keys and record codecs. Not a migration API.
///
/// # Errors
/// Returns codec errors or rejects fixtures beyond 100,000 schemas.
pub fn schema_fixture_rows(count: usize) -> Result<BTreeMap<Vec<u8>, Bytes>> {
    if count > 100_000 {
        return Err(crate::error::CatalogError::Validation {
            message: "fixture too large".into(),
        });
    }
    let parent = CatalogRecordV1 {
        version: 1,
        id: "parent-id".into(),
        name: "parent".into(),
        description: None,
        properties: None,
        storage_root: None,
        created_at: 1,
        updated_at: 1,
        owner_principal_id: None,
    };
    let mut rows = BTreeMap::from([
        (
            name_index_key(CATALOG_KIND, None, "parent"),
            Bytes::from_static(b"parent-id"),
        ),
        (
            object_key(CATALOG_KIND, "parent-id"),
            encode_json(&parent, "parent")?,
        ),
    ]);
    for i in 0..count {
        let record = SchemaRecordV1 {
            version: 1,
            id: format!("seed_{i:06}"),
            catalog_id: parent.id.clone(),
            name: format!("existing_{i:06}"),
            description: None,
            properties: None,
            storage_root: None,
            created_at: 1,
            updated_at: 1,
            owner_principal_id: None,
        };
        rows.insert(
            name_index_key(SCHEMA_KIND, Some(&parent.id), &record.name),
            Bytes::from(record.id.clone()),
        );
        rows.insert(
            object_key(SCHEMA_KIND, &record.id),
            encode_json(&record, "schema")?,
        );
    }
    Ok(rows)
}

/// The table-name index key under the first seeded schema.
#[must_use]
pub fn rename_fixture_name_key(name: &str) -> Vec<u8> {
    name_index_key(TABLE_KIND, Some("seed_000000"), name)
}

/// The production table row key for a stable table ID.
#[must_use]
pub fn rename_fixture_row_key(id: &str) -> Vec<u8> {
    object_key(TABLE_KIND, id)
}

/// Returns deterministic production rows for a bounded table-rename workload.
///
/// # Errors
/// Returns codec errors or rejects counts outside the fixture budget.
pub fn rename_fixture_rows(count: usize) -> Result<BTreeMap<Vec<u8>, Bytes>> {
    if !(1..=12).contains(&count) {
        return Err(crate::error::CatalogError::Validation {
            message: "rename fixture requires 1 to 12 tables".into(),
        });
    }
    let mut rows = schema_fixture_rows(1)?;
    for i in 0..count {
        let table = TableRecordV1 {
            version: 1,
            id: format!("table-{i:04}"),
            schema_id: "seed_000000".into(),
            name: format!("tables-{i:04}"),
            description: None,
            location: None,
            format: Some("delta".into()),
            table_type: None,
            properties: None,
            created_at: 1,
            updated_at: 1,
            owner_principal_id: None,
        };
        rows.insert(
            rename_fixture_name_key(&table.name),
            Bytes::from(table.id.clone()),
        );
        rows.insert(
            object_key(TABLE_KIND, &table.id),
            encode_json(&table, "rename seed table")?,
        );
    }
    Ok(rows)
}
