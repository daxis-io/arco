//! Column identity within one authorized catalog scope.

use std::collections::BTreeSet;

use crate::{CatalogError, Column, Result, writer::runtime_uuid_v7_is_valid};

/// Validate one table's catalog records before disclosing their identities.
/// Legacy registrations may repeat names and ordinals. Only IDs must be unique.
///
/// # Errors
///
/// Returns an invariant violation for invalid parentage, malformed IDs or
/// duplicate IDs. Messages omit record values.
pub fn validate_catalog_columns(table_id: &str, records: &[Column]) -> Result<()> {
    let invalid = |message: &str| CatalogError::InvariantViolation {
        message: message.to_owned(),
    };
    if table_id.trim().is_empty() {
        return Err(invalid("missing catalog table ID"));
    }
    let mut ids = BTreeSet::new();
    for column in records {
        if column.table_id != table_id {
            return Err(invalid("foreign catalog column"));
        }
        if !runtime_uuid_v7_is_valid(&column.id) {
            return Err(invalid("invalid catalog column UUIDv7"));
        }
        if !ids.insert(&column.id) {
            return Err(invalid("duplicate catalog column ID"));
        }
    }
    Ok(())
}
