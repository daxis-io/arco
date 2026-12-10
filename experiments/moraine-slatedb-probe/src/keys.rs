//! Byte-exact copies of the `control/v1` catalog key encoding, plus the
//! probe's private metadata keys and table-row decoding.
//!
//! The authority encoders are private to `arco-catalog`
//! (`catalog_authority.rs`: key tags at lines 50-65, `object_key`,
//! `name_index_key` and `push_component` at lines 4600-4663 of the probe's
//! base commit). The probe re-derives them here and the `rename_read` tests
//! validate every derived key against what the real authority returns
//! through `read_at(token)`: the index value must be the stable table id the
//! catalog API returned, and the row under the object key must carry that id,
//! the schema id and the looked-up name.

use bytes::Bytes;
use serde::Deserialize;

use crate::ProbeError;

/// Authority key tag of stable-id object rows.
pub const OBJECT_KEY_TAG: u8 = 1;
/// Authority key tag of name-index rows.
pub const NAME_INDEX_KEY_TAG: u8 = 2;
/// Authority object kind of tables.
pub const TABLE_KIND: u8 = 3;
/// Probe-private metadata tag. Authority tags are 1 through 4, so this tag
/// never collides with a copied authority key.
pub const PROBE_META_TAG: u8 = 0xF0;

/// Appends one escaped, terminated key component (`0x00` becomes
/// `0x00 0xFF`; the terminator is `0x00 0x00`).
pub fn push_component(key: &mut Vec<u8>, component: &[u8]) {
    for byte in component {
        if *byte == 0 {
            key.extend_from_slice(&[0, 255]);
        } else {
            key.push(*byte);
        }
    }
    key.extend_from_slice(&[0, 0]);
}

/// Prefix of every table name-index row under one schema.
pub fn table_name_index_prefix(schema_id: &str) -> Vec<u8> {
    let mut key = vec![NAME_INDEX_KEY_TAG, TABLE_KIND];
    push_component(&mut key, schema_id.as_bytes());
    key
}

/// Name-index key of one table name under one schema.
pub fn table_name_index_key(schema_id: &str, name: &str) -> Vec<u8> {
    let mut key = table_name_index_prefix(schema_id);
    push_component(&mut key, name.as_bytes());
    key
}

/// Prefix of every table object row.
pub fn table_object_prefix() -> Vec<u8> {
    vec![OBJECT_KEY_TAG, TABLE_KIND]
}

/// Object-row key of one table id.
pub fn table_object_key(table_id: &str) -> Vec<u8> {
    let mut key = table_object_prefix();
    push_component(&mut key, table_id.as_bytes());
    key
}

/// Decodes the table name from a full name-index key under `schema_id`.
///
/// Returns `None` unless the key is exactly
/// `table_name_index_key(schema_id, name)` for some UTF-8 `name`.
pub fn decode_table_name(schema_id: &str, key: &[u8]) -> Option<String> {
    let prefix = table_name_index_prefix(schema_id);
    let rest = key.strip_prefix(prefix.as_slice())?;
    let mut name = Vec::with_capacity(rest.len());
    let mut bytes = rest.iter();
    while let Some(byte) = bytes.next() {
        if *byte != 0 {
            name.push(*byte);
            continue;
        }
        match bytes.next() {
            Some(255) => name.push(0),
            Some(0) if bytes.next().is_none() => {
                let name = String::from_utf8(name).ok()?;
                return (table_name_index_key(schema_id, &name) == key).then_some(name);
            }
            _ => return None,
        }
    }
    None
}

/// Key of the projection watermark record.
pub fn watermark_key() -> Vec<u8> {
    vec![PROBE_META_TAG, b'w']
}

/// Prefix of the applied-lineage records (`logical sequence -> manifest id`).
pub fn lineage_prefix() -> Vec<u8> {
    vec![PROBE_META_TAG, b'l']
}

/// Lineage key of one logical sequence.
pub fn lineage_key(logical_sequence: u64) -> Vec<u8> {
    let mut key = lineage_prefix();
    key.extend_from_slice(&logical_sequence.to_be_bytes());
    key
}

/// Prefix of every probe metadata key.
pub fn meta_prefix() -> Vec<u8> {
    vec![PROBE_META_TAG]
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TableRowHead {
    id: String,
    schema_id: String,
    name: String,
}

/// One table row as stored by the authority (JSON `TableRecordV1` bytes),
/// with the fields the lookup validates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRow {
    /// Stable table id.
    pub id: String,
    /// Parent schema id.
    pub schema_id: String,
    /// Table name recorded in the row.
    pub name: String,
    /// Raw authority row bytes.
    pub bytes: Bytes,
}

impl TableRow {
    /// Decodes and validates one row read through `index_id` for `name`
    /// under `schema_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ProbeError::Invariant`] when the row is not valid table JSON
    /// or disagrees with the index entry that led to it.
    pub fn decode_for(
        bytes: Bytes,
        schema_id: &str,
        name: &str,
        index_id: &str,
    ) -> Result<Self, ProbeError> {
        let row = Self::decode(bytes)?;
        if row.id != index_id || row.schema_id != schema_id || row.name != name {
            return Err(ProbeError::Invariant(format!(
                "table row (id {}, schema {}, name {}) disagrees with index entry \
                 (id {index_id}, schema {schema_id}, name {name})",
                row.id, row.schema_id, row.name
            )));
        }
        Ok(row)
    }

    /// Decodes one row without cross-checking an index entry.
    ///
    /// # Errors
    ///
    /// Returns [`ProbeError::Invariant`] when the bytes are not table JSON.
    pub fn decode(bytes: Bytes) -> Result<Self, ProbeError> {
        let head: TableRowHead = serde_json::from_slice(&bytes)
            .map_err(|error| ProbeError::Invariant(format!("undecodable table row: {error}")))?;
        Ok(Self {
            id: head.id,
            schema_id: head.schema_id,
            name: head.name,
            bytes,
        })
    }
}

/// Decodes a name-index value (the UTF-8 stable table id).
///
/// # Errors
///
/// Returns [`ProbeError::Invariant`] for a non-UTF-8 value.
pub fn decode_index_id(bytes: &[u8]) -> Result<String, ProbeError> {
    String::from_utf8(bytes.to_vec())
        .map_err(|error| ProbeError::Invariant(format!("non-UTF-8 table id in index: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_keys_round_trip_including_escaped_nul_bytes() {
        for name in ["orders", "orders_v2", "a\0b", "\0", "x\0\0y", ""] {
            let key = table_name_index_key("schema-1", name);
            assert_eq!(decode_table_name("schema-1", &key).as_deref(), Some(name));
        }
    }

    #[test]
    fn decoding_rejects_other_schemas_truncation_and_trailing_bytes() {
        let key = table_name_index_key("schema-1", "orders");
        assert_eq!(decode_table_name("schema-2", &key), None);
        assert_eq!(decode_table_name("schema-1", &key[..key.len() - 1]), None);
        let mut trailing = key.clone();
        trailing.push(b'x');
        assert_eq!(decode_table_name("schema-1", &trailing), None);
        let mut bad_escape = table_name_index_prefix("schema-1");
        bad_escape.extend_from_slice(&[b'a', 0, 7, 0, 0]);
        assert_eq!(decode_table_name("schema-1", &bad_escape), None);
    }

    #[test]
    fn schema_prefixes_do_not_alias_across_component_boundaries() {
        // "ab" + name "c" must never share a key with "a" + name "bc".
        assert_ne!(
            table_name_index_key("ab", "c"),
            table_name_index_key("a", "bc")
        );
        assert!(!table_name_index_key("ab", "c").starts_with(&table_name_index_prefix("a")));
    }

    #[test]
    fn probe_metadata_keys_are_outside_the_authority_tag_space() {
        for key in [watermark_key(), lineage_key(7), meta_prefix()] {
            assert!(key[0] > 4, "metadata key collides with authority tags");
        }
        assert!(lineage_key(1) < lineage_key(256));
    }
}
