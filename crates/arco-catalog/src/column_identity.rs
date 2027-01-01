//! Column identity within one authorized catalog scope.
//!
//! Storage formats can use their own field IDs. This view only describes the
//! catalog records that were read together at one revision.

use std::collections::BTreeSet;

use crate::{CatalogError, Column, Result};

/// Stable key of a registered column within the caller's catalog scope.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ColumnIdentity<'a> {
    /// Parent catalog table.
    pub table_id: &'a str,
    /// Catalog column ID, independent of name and position.
    pub column_id: &'a str,
}

impl Column {
    /// Return this column's catalog identity.
    #[must_use]
    pub fn identity(&self) -> ColumnIdentity<'_> {
        ColumnIdentity {
            table_id: &self.table_id,
            column_id: &self.id,
        }
    }
}

/// Validated columns of one catalog table in ordinal order.
#[derive(Debug)]
pub struct CatalogColumns<'a> {
    columns: Vec<&'a Column>,
}

impl<'a> CatalogColumns<'a> {
    /// Check the IDs, parentage and shape of one table's column records.
    /// The caller supplies a table and columns from the same authorized read.
    ///
    /// # Errors
    ///
    /// Returns an invariant violation for foreign columns, blank IDs or types,
    /// duplicate IDs or names, or noncontiguous ordinals.
    pub fn new(table_id: &str, records: &'a [Column]) -> Result<Self> {
        let mut columns: Vec<_> = records.iter().collect();
        columns.sort_unstable_by_key(|column| column.ordinal);
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        if table_id.trim().is_empty()
            || columns.iter().enumerate().any(|(index, column)| {
                column.table_id != table_id
                    || column.id.trim().is_empty()
                    || !ids.insert(column.identity())
                    || column.name.trim().is_empty()
                    || !names.insert(&column.name)
                    || column.data_type.trim().is_empty()
                    || usize::try_from(column.ordinal) != Ok(index)
            })
        {
            return Err(CatalogError::InvariantViolation {
                message: "invalid catalog column identity or schema".to_owned(),
            });
        }
        Ok(Self { columns })
    }

    /// Find a column only by its table and column IDs. Never fall back to a name.
    #[must_use]
    pub fn get(&self, identity: ColumnIdentity<'_>) -> Option<&'a Column> {
        self.columns
            .iter()
            .copied()
            .find(|column| column.identity() == identity)
    }

    /// The columns ordered by their current catalog positions.
    #[must_use]
    pub fn by_ordinal(&self) -> &[&'a Column] {
        &self.columns
    }
}
