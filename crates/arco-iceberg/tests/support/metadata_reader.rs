//! Shared by the frozen corpus and the local metadata scan.

use iceberg::spec::{
    PartitionSpec, Schema as IcebergSchema, SnapshotReference, SortOrder, Summary,
    TableMetadata as IcebergMetadata,
};
use serde::Deserialize;
use serde_json::{Value, json};

/// Parse the original bytes and explain structural refusals using upstream types.
pub fn read_metadata(bytes: &[u8]) -> Result<IcebergMetadata, String> {
    serde_json::from_slice(bytes).map_err(|err| {
        serde_json::from_slice(bytes)
            .map_or_else(|_| err.to_string(), |raw| diagnose_rejection(raw, &err))
    })
}

/// Names the cause when iceberg-rust rejects an entry.
///
/// iceberg-rust deserializes metadata through an untagged enum, so a
/// structural mismatch only reports "did not match any variant". Parsing the
/// components on their own names the cause.
fn diagnose_rejection(mut raw: Value, err: &serde_json::Error) -> String {
    let message = err.to_string();
    if !message.contains("did not match any variant") {
        return message;
    }
    let format_version = raw.get("format-version").and_then(Value::as_i64);
    if format_version == Some(3)
        && let Some(fields) = raw.as_object_mut()
        && !fields.contains_key("next-row-id")
    {
        // Name every cause, not just the first: retry with a `next-row-id`.
        fields.insert("next-row-id".into(), json!(0));
        return match IcebergMetadata::deserialize(&raw) {
            Ok(_) => "v3 metadata has no next-row-id; it parses once one is added".to_string(),
            Err(err) => format!(
                "v3 metadata has no next-row-id; with one added: {}",
                diagnose_rejection(raw, &err)
            ),
        };
    }
    for schema in array(&raw, "schemas") {
        if let Err(err) = serde_json::from_value::<IcebergSchema>(schema.clone()) {
            return format!("schema {}: {err}", schema["schema-id"]);
        }
    }
    for spec in array(&raw, "partition-specs") {
        if let Err(err) = serde_json::from_value::<PartitionSpec>(spec.clone()) {
            return format!("partition spec {}: {err}", spec["spec-id"]);
        }
    }
    for order in array(&raw, "sort-orders") {
        if let Err(err) = serde_json::from_value::<SortOrder>(order.clone()) {
            return format!("sort order {}: {err}", order["order-id"]);
        }
    }
    if format_version.is_some_and(|version| version >= 2) {
        for snapshot in array(&raw, "snapshots") {
            let summary = snapshot.get("summary").cloned().unwrap_or(Value::Null);
            if let Err(err) = serde_json::from_value::<Summary>(summary) {
                return format!("snapshot {} summary: {err}", snapshot["snapshot-id"]);
            }
        }
    }
    if let Some(refs) = raw.get("refs").and_then(Value::as_object) {
        for (name, reference) in refs {
            if let Err(err) = serde_json::from_value::<SnapshotReference>(reference.clone()) {
                return format!("ref {name}: {err}");
            }
        }
    }
    message
}

/// Iterate over members of an optional metadata array.
pub fn array<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    value
        .get(key)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}
