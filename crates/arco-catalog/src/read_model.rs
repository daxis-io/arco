//! Immutable catalog read models pinned to published snapshot identity.

use std::collections::{BTreeMap, HashMap};

use arco_core::ScopedStorage;

use crate::error::{CatalogError, Result};
use crate::manifest::CatalogDomainManifest;
use crate::parquet_util;
use crate::writer::{Catalog, Column, Schema, Table};

/// Stable identity for one published catalog snapshot.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct CatalogSnapshotIdentity {
    snapshot_version: u64,
    manifest_id: String,
    last_commit_id: Option<String>,
}

impl CatalogSnapshotIdentity {
    /// Builds a snapshot identity from the immutable catalog manifest metadata.
    #[must_use]
    pub fn from_manifest(manifest: &CatalogDomainManifest) -> Self {
        Self {
            snapshot_version: manifest.snapshot_version,
            manifest_id: manifest.manifest_id.clone(),
            last_commit_id: manifest.last_commit_id.clone(),
        }
    }
}

impl From<&CatalogDomainManifest> for CatalogSnapshotIdentity {
    fn from(manifest: &CatalogDomainManifest) -> Self {
        Self::from_manifest(manifest)
    }
}

/// Immutable, decoded catalog snapshot state for hot metadata reads.
#[derive(Debug, Clone)]
pub struct CatalogReadModel {
    snapshot_version: u64,
    catalogs: Vec<Catalog>,
    namespaces: Vec<Schema>,
    catalogs_by_name: HashMap<String, Catalog>,
    namespaces_by_name: HashMap<String, Schema>,
    tables_by_id: HashMap<String, Table>,
    tables_by_namespace_id: HashMap<String, Vec<Table>>,
    columns_by_table_id: HashMap<String, Vec<Column>>,
}

impl CatalogReadModel {
    /// Loads and decodes all catalog snapshot files for one manifest.
    pub async fn load(storage: &ScopedStorage, manifest: &CatalogDomainManifest) -> Result<Self> {
        if manifest.snapshot_version == 0 {
            return Ok(Self::from_parts(0, Vec::new(), Vec::new(), &[], Vec::new()));
        }

        let version = manifest.snapshot_version;
        let catalogs_path = join_snapshot_path(&manifest.snapshot_path, "catalogs.parquet");
        let namespaces_path = join_snapshot_path(&manifest.snapshot_path, "namespaces.parquet");
        let tables_path = join_snapshot_path(&manifest.snapshot_path, "tables.parquet");
        let columns_path = join_snapshot_path(&manifest.snapshot_path, "columns.parquet");

        let (catalog_bytes, namespace_bytes, table_bytes, column_bytes) = tokio::try_join!(
            storage.get_raw(&catalogs_path),
            storage.get_raw(&namespaces_path),
            storage.get_raw(&tables_path),
            storage.get_raw(&columns_path),
        )?;

        let catalogs = parquet_util::read_catalogs(&catalog_bytes)?
            .into_iter()
            .map(Catalog::try_from)
            .collect::<Result<Vec<_>>>()?;

        let namespaces = parquet_util::read_namespaces(&namespace_bytes)?
            .into_iter()
            .map(Schema::try_from)
            .collect::<Result<Vec<_>>>()?;

        let tables = parquet_util::read_tables(&table_bytes)?
            .into_iter()
            .map(Table::try_from)
            .collect::<Result<Vec<_>>>()?;

        let columns = parquet_util::read_columns(&column_bytes)?
            .into_iter()
            .map(Column::from)
            .collect::<Vec<_>>();

        Ok(Self::from_parts(
            version, catalogs, namespaces, &tables, columns,
        ))
    }

    /// Builds an immutable read model from already-decoded snapshot parts.
    #[must_use]
    pub fn from_parts(
        snapshot_version: u64,
        catalogs: Vec<Catalog>,
        namespaces: Vec<Schema>,
        tables: &[Table],
        columns: Vec<Column>,
    ) -> Self {
        let catalogs_by_name = catalogs
            .iter()
            .map(|catalog| (catalog.name.clone(), catalog.clone()))
            .collect::<HashMap<_, _>>();

        let mut namespaces_by_name = HashMap::new();
        for namespace in &namespaces {
            namespaces_by_name
                .entry(namespace.name.clone())
                .or_insert_with(|| namespace.clone());
        }

        let tables_by_id = tables
            .iter()
            .map(|table| (table.id.clone(), table.clone()))
            .collect::<HashMap<_, _>>();

        let mut tables_by_namespace_id: HashMap<String, Vec<Table>> = HashMap::new();
        for table in tables {
            tables_by_namespace_id
                .entry(table.namespace_id.clone())
                .or_default()
                .push(table.clone());
        }

        let mut columns_by_table_id: HashMap<String, Vec<Column>> = HashMap::new();
        for column in columns {
            columns_by_table_id
                .entry(column.table_id.clone())
                .or_default()
                .push(column);
        }
        for columns in columns_by_table_id.values_mut() {
            columns.sort_by_key(|column| column.ordinal);
        }

        Self {
            snapshot_version,
            catalogs,
            namespaces,
            catalogs_by_name,
            namespaces_by_name,
            tables_by_id,
            tables_by_namespace_id,
            columns_by_table_id,
        }
    }

    /// Estimates the memory this decoded model owns, rounded up.
    ///
    /// Counts every copy of every row, since the maps clone rows, and charges
    /// vector and map capacity rather than length. The size of the Parquet
    /// files is not a usable proxy: they are compressed and hold each row once.
    pub(crate) fn estimated_bytes(&self) -> usize {
        let Self {
            snapshot_version: _,
            catalogs,
            namespaces,
            catalogs_by_name,
            namespaces_by_name,
            tables_by_id,
            tables_by_namespace_id,
            columns_by_table_id,
        } = self;
        size_of::<Self>()
            + rows(catalogs, catalog_heap)
            + rows(namespaces, schema_heap)
            + map(catalogs_by_name, catalog_heap)
            + map(namespaces_by_name, schema_heap)
            + map(tables_by_id, table_heap)
            + map(tables_by_namespace_id, |tables| rows(tables, table_heap))
            + map(columns_by_table_id, |columns| rows(columns, column_heap))
    }

    /// Lists catalogs from this snapshot.
    #[must_use]
    pub fn list_catalogs(&self) -> Vec<Catalog> {
        self.catalogs.clone()
    }

    /// Gets a catalog by name from this snapshot.
    #[must_use]
    pub fn get_catalog(&self, name: &str) -> Option<Catalog> {
        self.catalogs_by_name.get(name).cloned()
    }

    /// Lists all namespaces from this snapshot.
    #[must_use]
    pub fn list_namespaces(&self) -> Vec<Schema> {
        self.namespaces.clone()
    }

    /// Gets a namespace by name from this snapshot.
    #[must_use]
    pub fn get_namespace(&self, name: &str) -> Option<Schema> {
        self.namespaces_by_name.get(name).cloned()
    }

    /// Lists schemas within a catalog while preserving legacy default-catalog behavior.
    pub fn list_schemas(&self, catalog: &str) -> Result<Vec<Schema>> {
        if self.snapshot_version == 0 {
            return Err(CatalogError::NotFound {
                entity: "catalog".into(),
                name: catalog.to_string(),
            });
        }

        let default_catalog_id = self
            .catalogs_by_name
            .get("default")
            .map(|catalog| catalog.id.as_str());
        let requested_catalog_id = self
            .catalogs_by_name
            .get(catalog)
            .map(|catalog| catalog.id.as_str());

        let effective_requested_catalog_id = if let Some(id) = requested_catalog_id {
            Some(id)
        } else if catalog == "default" {
            default_catalog_id
        } else {
            return Err(CatalogError::NotFound {
                entity: "catalog".into(),
                name: catalog.to_string(),
            });
        };

        Ok(self
            .namespaces
            .iter()
            .filter(|namespace| {
                effective_requested_catalog_id.map_or_else(
                    || namespace.catalog_id.is_none(),
                    |requested| {
                        namespace.catalog_id.as_deref().or(default_catalog_id) == Some(requested)
                    },
                )
            })
            .cloned()
            .collect())
    }

    /// Lists tables by namespace identifier.
    #[must_use]
    pub fn list_tables_for_namespace_id(&self, namespace_id: &str) -> Vec<Table> {
        self.tables_by_namespace_id
            .get(namespace_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Lists tables by legacy namespace name.
    pub fn list_tables(&self, namespace: &str) -> Result<Vec<Table>> {
        if self.snapshot_version == 0 {
            return Err(CatalogError::NotFound {
                entity: "namespace".into(),
                name: namespace.to_string(),
            });
        }

        let namespace_id = self
            .namespaces_by_name
            .get(namespace)
            .map(|namespace| namespace.id.as_str())
            .ok_or_else(|| CatalogError::NotFound {
                entity: "namespace".into(),
                name: namespace.to_string(),
            })?;

        Ok(self.list_tables_for_namespace_id(namespace_id))
    }

    /// Lists tables within a schema in a catalog.
    pub fn list_tables_in_schema(&self, catalog: &str, schema: &str) -> Result<Vec<Table>> {
        let namespace_id = self
            .list_schemas(catalog)?
            .iter()
            .find(|namespace| namespace.name == schema)
            .map(|namespace| namespace.id.clone())
            .ok_or_else(|| CatalogError::NotFound {
                entity: "schema".into(),
                name: format!("{catalog}.{schema}"),
            })?;
        Ok(self.list_tables_for_namespace_id(namespace_id.as_str()))
    }

    /// Gets a table by legacy namespace name and table name.
    pub fn get_table(&self, namespace: &str, name: &str) -> Result<Option<Table>> {
        let tables = self.list_tables(namespace)?;
        Ok(tables.into_iter().find(|table| table.name == name))
    }

    /// Gets a table by catalog, schema, and table name.
    pub fn get_table_in_schema(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<Table>> {
        let tables = self.list_tables_in_schema(catalog, schema)?;
        Ok(tables.into_iter().find(|candidate| candidate.name == table))
    }

    /// Returns the registered tables at this snapshot's single catalog cut.
    pub(crate) fn tables(&self) -> impl Iterator<Item = &Table> {
        self.tables_by_namespace_id.values().flatten()
    }

    /// Gets a table by stable table identifier.
    #[must_use]
    pub fn get_table_by_id(&self, table_id: &str) -> Option<Table> {
        self.tables_by_id.get(table_id).cloned()
    }

    pub(crate) fn explicit_table_catalog_id(
        &self,
        table_id: &str,
        namespace_id: &str,
    ) -> Option<String> {
        let table = self.tables_by_id.get(table_id)?;
        if table.namespace_id != namespace_id {
            return None;
        }
        let schema = self
            .namespaces
            .iter()
            .find(|schema| schema.id == table.namespace_id)?;
        let id = schema.catalog_id.as_ref()?;
        self.catalogs
            .iter()
            .any(|catalog| &catalog.id == id)
            .then(|| id.clone())
    }

    /// Lists columns for a table by stable table identifier.
    #[must_use]
    pub fn get_columns(&self, table_id: &str) -> Vec<Column> {
        self.columns_by_table_id
            .get(table_id)
            .cloned()
            .unwrap_or_default()
    }
}

fn join_snapshot_path(dir: &str, file: &str) -> String {
    format!("{}/{file}", dir.trim_end_matches('/'))
}

/// Allocator bookkeeping and rounding charged to each heap block.
const BLOCK_OVERHEAD: usize = 16;

const fn block(bytes: usize) -> usize {
    if bytes == 0 {
        0
    } else {
        bytes + BLOCK_OVERHEAD
    }
}

fn text(value: &String) -> usize {
    block(value.capacity())
}

fn optional_text(value: Option<&String>) -> usize {
    value.map_or(0, text)
}

fn rows<T>(values: &Vec<T>, heap: impl Fn(&T) -> usize) -> usize {
    block(values.capacity() * size_of::<T>()) + values.iter().map(heap).sum::<usize>()
}

/// A hash map has at most 4/3 as many buckets as its capacity, plus one control
/// byte for each bucket and a trailing group.
fn map<V>(values: &HashMap<String, V>, heap: impl Fn(&V) -> usize) -> usize {
    let buckets = values.capacity() + values.capacity() / 2;
    block(buckets * (size_of::<(String, V)>() + 1))
        + BLOCK_OVERHEAD
        + values
            .iter()
            .map(|(key, value)| text(key) + heap(value))
            .sum::<usize>()
}

/// B-tree nodes hold up to 11 entries and, apart from the root, at least 5.
/// Charging two nodes for every 5 entries also covers the inner nodes.
fn properties(values: Option<&BTreeMap<String, String>>) -> usize {
    const NODE: usize = 11 * size_of::<(String, String)>() + 128;
    values.map_or(0, |values| {
        2 * values.len().div_ceil(5) * block(NODE)
            + values
                .iter()
                .map(|(key, value)| text(key) + text(value))
                .sum::<usize>()
    })
}

// The row functions name every field, so a new field must be accounted for here.

fn catalog_heap(catalog: &Catalog) -> usize {
    let Catalog {
        id,
        name,
        description,
        properties: values,
        storage_root,
        created_at: _,
        updated_at: _,
        owner_principal_id,
    } = catalog;
    text(id)
        + text(name)
        + optional_text(description.as_ref())
        + properties(values.as_ref())
        + optional_text(storage_root.as_ref())
        + optional_text(owner_principal_id.as_ref())
}

fn schema_heap(schema: &Schema) -> usize {
    let Schema {
        id,
        catalog_id,
        name,
        description,
        properties: values,
        storage_root,
        created_at: _,
        updated_at: _,
        owner_principal_id,
    } = schema;
    text(id)
        + optional_text(catalog_id.as_ref())
        + text(name)
        + optional_text(description.as_ref())
        + properties(values.as_ref())
        + optional_text(storage_root.as_ref())
        + optional_text(owner_principal_id.as_ref())
}

fn table_heap(table: &Table) -> usize {
    let Table {
        id,
        namespace_id,
        name,
        description,
        location,
        format,
        table_type,
        properties: values,
        created_at: _,
        updated_at: _,
        owner_principal_id,
    } = table;
    text(id)
        + text(namespace_id)
        + text(name)
        + optional_text(description.as_ref())
        + optional_text(location.as_ref())
        + optional_text(format.as_ref())
        + optional_text(table_type.as_ref())
        + properties(values.as_ref())
        + optional_text(owner_principal_id.as_ref())
}

fn column_heap(column: &Column) -> usize {
    let Column {
        id,
        table_id,
        name,
        data_type,
        is_nullable: _,
        ordinal: _,
        description,
    } = column;
    text(id) + text(table_id) + text(name) + text(data_type) + optional_text(description.as_ref())
}
