//! Tier-1 DDL event payloads for ledger-driven compaction.
//!
//! These payloads represent strongly-consistent catalog mutations that are
//! appended to the ledger while holding the Tier-1 lock. The compactor applies
//! them to produce new Parquet snapshots.

use serde::{Deserialize, Serialize};

use arco_core::CatalogEventPayload;

use crate::authz::formats::ADR045_FORMAT_LEVEL_1;

use crate::parquet_util::{
    CatalogRecord, ColumnRecord, LineageEdgeRecord, NamespaceRecord, TableRecord,
};

/// Native metastore events used by the catalog product kernel.
pub type MetastoreDdlEvent = crate::metastore::events::MetastoreEvent;

mod sealed {
    /// Only this crate's ledger payload types are classified.
    pub trait Sealed {}
}

/// The ADR-045 format level a ledger payload needs (section 14.3), read from
/// its typed fields: 0 for the old formats, [`ADR045_FORMAT_LEVEL_1`] when it
/// carries an owner (or any other level 1 field).
///
/// The public ledger writers ([`crate::Tier1Writer::append_ledger_event`] and
/// its variants) append only payloads that implement this trait, and the
/// trait is sealed: no type outside this crate is classified, so an unknown
/// payload type, such as one carrying a binding, cannot be appended at all.
///
/// ```compile_fail,E0277
/// use arco_catalog::tier1_events::LedgerPayloadFormat;
/// #[derive(serde::Serialize)]
/// struct Unclassified {
///     binding: String,
/// }
/// fn level<T: LedgerPayloadFormat>(payload: &T) -> u32 {
///     payload.required_format_level()
/// }
/// let _ = level(&Unclassified { binding: "alice".into() });
/// ```
pub trait LedgerPayloadFormat: sealed::Sealed {
    /// The format level this payload needs.
    fn required_format_level(&self) -> u32;
}

/// The format level of a stored ledger event's payload, from its typed
/// payload: the event is decoded by its event type and version into the
/// payload type that classifies it (ADR-045 section 14.3).
///
/// Used where an event is published from its stored JSON (recovering a
/// catalog transaction's event intent), so recovery goes through the same
/// typed admission as an append; [`crate::EventWriter`] classifies its
/// serialized payload the same way. An event type or version this binary
/// does
/// not classify, a payload that does not decode, and a payload carrying a
/// field its typed form does not (which would otherwise be published
/// unclassified) are refused.
///
/// # Errors
///
/// Returns an unsupported-format error for any of those.
pub(crate) fn stored_payload_format_level(
    event_type: &str,
    event_version: u32,
    payload: &serde_json::Value,
) -> crate::error::Result<u32> {
    let classify = typed_classifier(event_type, event_version).ok_or_else(|| {
        unclassified(format!(
            "ledger event {event_type} version {event_version} is not classified by this binary"
        ))
    })?;
    classify(payload)
}

/// The typed classification of a ledger event type and version, if this
/// binary classifies it: the Tier-1 DDL payloads.
pub(crate) fn typed_classifier(
    event_type: &str,
    event_version: u32,
) -> Option<fn(&serde_json::Value) -> crate::error::Result<u32>> {
    match (event_type, event_version) {
        (CatalogDdlEvent::EVENT_TYPE, CatalogDdlEvent::EVENT_VERSION) => {
            Some(typed_level::<CatalogDdlEvent>)
        }
        (CatalogDdlEventV2::EVENT_TYPE, CatalogDdlEventV2::EVENT_VERSION) => {
            Some(typed_level::<CatalogDdlEventV2>)
        }
        (CatalogDdlEventV3::EVENT_TYPE, CatalogDdlEventV3::EVENT_VERSION) => {
            Some(typed_level::<CatalogDdlEventV3>)
        }
        (CatalogDdlEventV4::EVENT_TYPE, CatalogDdlEventV4::EVENT_VERSION) => {
            Some(typed_level::<CatalogDdlEventV4>)
        }
        (LineageDdlEvent::EVENT_TYPE, LineageDdlEvent::EVENT_VERSION) => {
            Some(typed_level::<LineageDdlEvent>)
        }
        _ => None,
    }
}

/// The typed classification of a ledger event type and version that an
/// append may write, if this binary classifies it: the Tier-1 DDL payloads
/// ([`typed_classifier`]) and the Tier-2 execution payload
/// [`crate::MaterializationRecord`]. Every other type and version is
/// unclassified, and no ledger writer appends it.
pub(crate) fn ledger_classifier(
    event_type: &str,
    event_version: u32,
) -> Option<fn(&serde_json::Value) -> crate::error::Result<u32>> {
    use crate::compactor::MaterializationRecord;
    typed_classifier(event_type, event_version).or(match (event_type, event_version) {
        (MaterializationRecord::EVENT_TYPE, MaterializationRecord::EVENT_VERSION) => {
            Some(typed_level::<MaterializationRecord>)
        }
        _ => None,
    })
}

impl sealed::Sealed for crate::compactor::MaterializationRecord {}

/// A materialization record carries no owner, binding or other new-format
/// field: format level 0. A stored one with any field its typed form lacks
/// is refused by the typed decode, not classified.
impl LedgerPayloadFormat for crate::compactor::MaterializationRecord {
    fn required_format_level(&self) -> u32 {
        0
    }
}

fn unclassified(message: String) -> crate::error::CatalogError {
    crate::error::CatalogError::UnsupportedAuthorityFormat { message }
}

fn typed_level<T>(payload: &serde_json::Value) -> crate::error::Result<u32>
where
    T: serde::de::DeserializeOwned + Serialize + LedgerPayloadFormat,
{
    let typed: T = serde_json::from_value(payload.clone())
        .map_err(|error| unclassified(format!("ledger payload does not decode: {error}")))?;
    let reencoded = serde_json::to_value(&typed)
        .map_err(|error| unclassified(format!("ledger payload does not encode: {error}")))?;
    if !keeps_every_field(payload, &reencoded) {
        return Err(unclassified(
            "ledger payload carries fields this binary does not classify".into(),
        ));
    }
    Ok(typed.required_format_level())
}

/// Whether every field of `stored` survives decoding into the typed form,
/// recursively. The typed form may add defaulted fields; it must drop none.
pub(crate) fn keeps_every_field(stored: &serde_json::Value, typed: &serde_json::Value) -> bool {
    match (stored, typed) {
        (serde_json::Value::Object(stored), serde_json::Value::Object(typed)) => {
            // A stored `null` carries nothing, so the typed form may omit it.
            stored.iter().all(|(key, value)| {
                typed
                    .get(key)
                    .map_or_else(|| value.is_null(), |typed| keeps_every_field(value, typed))
            })
        }
        (serde_json::Value::Array(stored), serde_json::Value::Array(typed)) => {
            stored.len() == typed.len()
                && stored
                    .iter()
                    .zip(typed)
                    .all(|(stored, typed)| keeps_every_field(stored, typed))
        }
        (serde_json::Value::Null, _) => true,
        (stored, typed) => stored == typed,
    }
}

/// The level of a payload whose only level 1 field is an owner.
const fn owner_level(owned: bool) -> u32 {
    if owned { ADR045_FORMAT_LEVEL_1 } else { 0 }
}

/// Catalog domain DDL events (namespaces, tables, columns).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CatalogDdlEvent {
    /// Create a namespace (records include IDs/timestamps chosen by API).
    NamespaceCreated {
        /// The namespace record to create.
        namespace: NamespaceRecord,
    },
    /// Update namespace metadata.
    NamespaceUpdated {
        /// The updated namespace record.
        namespace: NamespaceRecord,
    },
    /// Delete a namespace by ID.
    NamespaceDeleted {
        /// ID of the namespace to delete.
        namespace_id: String,
        /// Name of the namespace (for verification).
        namespace_name: String,
    },
    /// Register a new table (with initial column set).
    TableRegistered {
        /// The table record to register.
        table: TableRecord,
        /// Initial columns for the table.
        columns: Vec<ColumnRecord>,
    },
    /// Update table metadata (description/location/format).
    TableUpdated {
        /// The updated table record.
        table: TableRecord,
    },
    /// Drop a table and its columns.
    TableDropped {
        /// ID of the table to drop.
        table_id: String,
        /// Namespace ID containing the table.
        namespace_id: String,
        /// Name of the table (for verification).
        table_name: String,
    },
    /// Rename a table within the same namespace.
    TableRenamed {
        /// ID of the table to rename.
        table_id: String,
        /// Namespace ID (must match existing table).
        namespace_id: String,
        /// Current name of the table (for verification).
        old_name: String,
        /// New name for the table.
        new_name: String,
        /// Updated timestamp in milliseconds.
        updated_at: i64,
    },
}

impl CatalogDdlEvent {
    /// The ID of the existing table this event changes, if it changes one.
    #[must_use]
    pub fn changed_table_id(&self) -> Option<&str> {
        match self {
            Self::TableUpdated { table } => Some(&table.id),
            Self::TableDropped { table_id, .. } | Self::TableRenamed { table_id, .. } => {
                Some(table_id)
            }
            Self::NamespaceCreated { .. }
            | Self::NamespaceUpdated { .. }
            | Self::NamespaceDeleted { .. }
            | Self::TableRegistered { .. } => None,
        }
    }

    /// The ID of the schema that this event changes, or that holds its table.
    #[must_use]
    pub fn schema_id(&self) -> &str {
        match self {
            Self::NamespaceCreated { namespace } | Self::NamespaceUpdated { namespace } => {
                &namespace.id
            }
            Self::TableRegistered { table, .. } | Self::TableUpdated { table } => {
                &table.namespace_id
            }
            Self::NamespaceDeleted { namespace_id, .. }
            | Self::TableDropped { namespace_id, .. }
            | Self::TableRenamed { namespace_id, .. } => namespace_id,
        }
    }
}

impl CatalogEventPayload for CatalogDdlEvent {
    const EVENT_TYPE: &'static str = "catalog.ddl";
    const EVENT_VERSION: u32 = 1;
}

impl sealed::Sealed for CatalogDdlEvent {}

impl LedgerPayloadFormat for CatalogDdlEvent {
    fn required_format_level(&self) -> u32 {
        owner_level(match self {
            Self::NamespaceCreated { namespace } | Self::NamespaceUpdated { namespace } => {
                namespace.owner_principal_id.is_some()
            }
            Self::TableRegistered { table, .. } | Self::TableUpdated { table } => {
                table.owner_principal_id.is_some()
            }
            Self::NamespaceDeleted { .. }
            | Self::TableDropped { .. }
            | Self::TableRenamed { .. } => false,
        })
    }
}

/// Catalog domain DDL events (schema v2).
///
/// New variants MUST be introduced as new versions to preserve rolling upgrades:
/// deploy the `Tier1Compactor` that can read v2 before writers emit v2 events.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CatalogDdlEventV2 {
    /// Create a catalog (records include IDs/timestamps chosen by API).
    CatalogCreated {
        /// The catalog record to create.
        catalog: CatalogRecord,
    },
}

impl CatalogEventPayload for CatalogDdlEventV2 {
    const EVENT_TYPE: &'static str = "catalog.ddl";
    const EVENT_VERSION: u32 = 2;
}

impl sealed::Sealed for CatalogDdlEventV2 {}

impl LedgerPayloadFormat for CatalogDdlEventV2 {
    fn required_format_level(&self) -> u32 {
        owner_level(match self {
            Self::CatalogCreated { catalog } => catalog.owner_principal_id.is_some(),
        })
    }
}

/// Catalog domain DDL events (schema v3).
///
/// Version 3 adds catalog update/delete mutations without changing the
/// previously deployed v2 create-catalog envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CatalogDdlEventV3 {
    /// Update catalog metadata.
    CatalogUpdated {
        /// The updated catalog record.
        catalog: CatalogRecord,
    },
    /// Delete a catalog by ID.
    CatalogDeleted {
        /// ID of the catalog to delete.
        catalog_id: String,
        /// Name of the catalog (for verification).
        catalog_name: String,
    },
}

impl CatalogEventPayload for CatalogDdlEventV3 {
    const EVENT_TYPE: &'static str = "catalog.ddl";
    const EVENT_VERSION: u32 = 3;
}

impl sealed::Sealed for CatalogDdlEventV3 {}

impl LedgerPayloadFormat for CatalogDdlEventV3 {
    fn required_format_level(&self) -> u32 {
        owner_level(match self {
            Self::CatalogUpdated { catalog } => catalog.owner_principal_id.is_some(),
            Self::CatalogDeleted { .. } => false,
        })
    }
}

/// Catalog domain DDL events (schema v4).
///
/// Version 4 adds explicit catalog/schema rename envelopes so name changes stay
/// auditable and identity checks remain strict.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CatalogDdlEventV4 {
    /// Rename a catalog and optionally update its other UC-facing metadata.
    CatalogRenamed {
        /// The renamed catalog record.
        catalog: CatalogRecord,
        /// Previous catalog name for identity verification.
        old_name: String,
    },
    /// Rename a schema and optionally update its other UC-facing metadata.
    NamespaceRenamed {
        /// The renamed namespace record.
        namespace: NamespaceRecord,
        /// Previous schema name for identity verification.
        old_name: String,
    },
}

impl CatalogEventPayload for CatalogDdlEventV4 {
    const EVENT_TYPE: &'static str = "catalog.ddl";
    const EVENT_VERSION: u32 = 4;
}

impl sealed::Sealed for CatalogDdlEventV4 {}

impl LedgerPayloadFormat for CatalogDdlEventV4 {
    fn required_format_level(&self) -> u32 {
        owner_level(match self {
            Self::CatalogRenamed { catalog, .. } => catalog.owner_principal_id.is_some(),
            Self::NamespaceRenamed { namespace, .. } => namespace.owner_principal_id.is_some(),
        })
    }
}

/// Lineage domain DDL events.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LineageDdlEvent {
    /// Append one or more lineage edges.
    EdgesAdded {
        /// The lineage edges to add.
        edges: Vec<LineageEdgeRecord>,
    },
}

impl CatalogEventPayload for LineageDdlEvent {
    const EVENT_TYPE: &'static str = "lineage.ddl";
    const EVENT_VERSION: u32 = 1;
}

impl sealed::Sealed for LineageDdlEvent {}

impl LedgerPayloadFormat for LineageDdlEvent {
    fn required_format_level(&self) -> u32 {
        match self {
            Self::EdgesAdded { .. } => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog(owner: Option<&str>) -> CatalogRecord {
        CatalogRecord {
            id: "cat".into(),
            name: "sales".into(),
            description: None,
            created_at: 1,
            updated_at: 1,
            properties_json: None,
            storage_root: None,
            owner_principal_id: owner.map(str::to_string),
        }
    }

    fn namespace(owner: Option<&str>) -> NamespaceRecord {
        NamespaceRecord {
            id: "ns".into(),
            catalog_id: None,
            name: "raw".into(),
            description: None,
            storage_root: None,
            properties_json: None,
            created_at: 1,
            updated_at: 1,
            owner_principal_id: owner.map(str::to_string),
        }
    }

    fn table(owner: Option<&str>) -> TableRecord {
        TableRecord {
            id: "tbl".into(),
            namespace_id: "ns".into(),
            name: "events".into(),
            description: None,
            location: None,
            format: None,
            created_at: 1,
            updated_at: 1,
            table_type: None,
            properties_json: None,
            owner_principal_id: owner.map(str::to_string),
        }
    }

    /// ADR-045 P2a review round 4 (blocker 5): every ledger payload type
    /// declares its format level from its typed fields, not from field-name
    /// sniffing: a variant that carries an owner needs level 1, and every
    /// other variant needs level 0.
    #[test]
    fn every_payload_variant_declares_its_format_level() {
        for (owner, level) in [(None, 0), (Some("alice"), ADR045_FORMAT_LEVEL_1)] {
            let v1 = [
                CatalogDdlEvent::NamespaceCreated {
                    namespace: namespace(owner),
                },
                CatalogDdlEvent::NamespaceUpdated {
                    namespace: namespace(owner),
                },
                CatalogDdlEvent::TableRegistered {
                    table: table(owner),
                    columns: Vec::new(),
                },
                CatalogDdlEvent::TableUpdated {
                    table: table(owner),
                },
            ];
            for event in &v1 {
                assert_eq!(event.required_format_level(), level, "{event:?}");
            }
            assert_eq!(
                CatalogDdlEventV2::CatalogCreated {
                    catalog: catalog(owner)
                }
                .required_format_level(),
                level
            );
            assert_eq!(
                CatalogDdlEventV3::CatalogUpdated {
                    catalog: catalog(owner)
                }
                .required_format_level(),
                level
            );
            assert_eq!(
                CatalogDdlEventV4::CatalogRenamed {
                    catalog: catalog(owner),
                    old_name: "old".into(),
                }
                .required_format_level(),
                level
            );
            assert_eq!(
                CatalogDdlEventV4::NamespaceRenamed {
                    namespace: namespace(owner),
                    old_name: "old".into(),
                }
                .required_format_level(),
                level
            );
        }
        let unowned = [
            CatalogDdlEvent::NamespaceDeleted {
                namespace_id: "ns".into(),
                namespace_name: "raw".into(),
            }
            .required_format_level(),
            CatalogDdlEvent::TableDropped {
                table_id: "tbl".into(),
                namespace_id: "ns".into(),
                table_name: "events".into(),
            }
            .required_format_level(),
            CatalogDdlEvent::TableRenamed {
                table_id: "tbl".into(),
                namespace_id: "ns".into(),
                old_name: "a".into(),
                new_name: "b".into(),
                updated_at: 1,
            }
            .required_format_level(),
            CatalogDdlEventV3::CatalogDeleted {
                catalog_id: "cat".into(),
                catalog_name: "sales".into(),
            }
            .required_format_level(),
            LineageDdlEvent::EdgesAdded { edges: Vec::new() }.required_format_level(),
        ];
        assert_eq!(unowned, [0; 5]);
    }
}
