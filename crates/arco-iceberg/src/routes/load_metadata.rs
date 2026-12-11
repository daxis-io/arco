//! Read-only compatibility at the REST load boundary (ADR-047).

use std::fmt::Display;

use arco_core::ScopedStorage;
use iceberg::spec::TableMetadata as IcebergMetadata;
use serde_json::{Map, Value, json};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::paths::resolve_metadata_path;
use crate::pointer::{EffectivePointer, IcebergTablePointer};
use crate::types::TableMetadata;

pub(super) async fn load_metadata(
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    pointer: &IcebergTablePointer,
    effective: &EffectivePointer,
) -> IcebergResult<TableMetadata> {
    let path = resolve_metadata_path(&effective.metadata_location, &ctx.tenant, &ctx.workspace)?;
    let bytes = storage
        .get_raw(&path)
        .await
        .map_err(|err| IcebergError::Internal {
            message: err.to_string(),
        })?;
    let strict_error = serde_json::from_slice::<IcebergMetadata>(&bytes).err();
    let mut metadata: TableMetadata = if strict_error.is_none() {
        project_metadata(&bytes)?
    } else {
        serde_json::from_slice(&bytes).map_err(invalid_metadata)?
    };
    if metadata.table_uuid.as_uuid() != &pointer.table_uuid {
        return Err(invalid_metadata("table UUID does not match its pointer"));
    }
    if let Some(err) = strict_error {
        if !legacy_empty_upgrade(storage, ctx, pointer, effective, &path, &metadata, &bytes).await {
            return Err(invalid_metadata(err));
        }

        // Iceberg initializes next-row-id to zero on the upgrade to v3.
        let normalized = append_fields(&bytes, [("next-row-id", "0")])?;
        serde_json::from_slice::<IcebergMetadata>(&normalized).map_err(invalid_metadata)?;
        metadata.extra.insert("next-row-id".into(), json!(0));
    }
    Ok(metadata)
}

fn project_metadata(bytes: &[u8]) -> IcebergResult<TableMetadata> {
    let metadata = match serde_json::from_slice::<TableMetadata>(bytes) {
        Ok(metadata) => metadata,
        Err(_) => {
            // F7: upstream omits empty collections and v1 has no sequence number.
            // Keep the Arco wire model so v1 refs and unmodeled fields survive.
            let raw: Map<String, Value> =
                serde_json::from_slice(bytes).map_err(invalid_metadata)?;
            let defaults = [
                ("snapshots", "[]"),
                ("snapshot-log", "[]"),
                ("metadata-log", "[]"),
                ("properties", "{}"),
                ("last-sequence-number", "0"),
            ]
            .into_iter()
            .filter(|(key, _)| {
                !raw.contains_key(*key)
                    && (*key != "last-sequence-number"
                        || raw.get("format-version").and_then(Value::as_i64) == Some(1))
            });
            let normalized = append_fields(bytes, defaults)?;
            serde_json::from_slice(&normalized).map_err(invalid_metadata)?
        }
    };
    if metadata.format_version == 3 {
        validate_v3_lineage(&metadata)?;
    }
    Ok(metadata)
}

fn validate_v3_lineage(metadata: &TableMetadata) -> IcebergResult<()> {
    let row_id = |value: &Value| value.as_i64().filter(|&id| id >= 0);
    let next = metadata
        .extra
        .get("next-row-id")
        .and_then(row_id)
        .ok_or_else(|| invalid_metadata("v3 next-row-id must be a nonnegative long"))?;

    for snapshot in &metadata.snapshots {
        let first = snapshot.extra.get("first-row-id").filter(|v| !v.is_null());
        let added = snapshot.extra.get("added-rows").filter(|v| !v.is_null());
        let valid = match (first, added) {
            (None, None) => true, // Snapshots that predate the upgrade have no row range.
            (Some(first), Some(added)) => row_id(first)
                .zip(row_id(added))
                .and_then(|(first, added)| first.checked_add(added))
                .is_some_and(|end| end <= next),
            _ => false,
        };
        if !valid {
            return Err(invalid_metadata(format!(
                "v3 snapshot {} has an invalid row range",
                snapshot.snapshot_id
            )));
        }
    }
    Ok(())
}

async fn legacy_empty_upgrade(
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    pointer: &IcebergTablePointer,
    effective: &EffectivePointer,
    path: &str,
    metadata: &TableMetadata,
    bytes: &[u8],
) -> bool {
    let previous = if effective.is_pending {
        // The committed record made pending visible but the pointer is not finalized.
        if pointer.last_sequence_number != 0 || pointer.current_snapshot_id.is_some() {
            return false;
        }
        &pointer.current_metadata_location
    } else {
        let Some(previous) = &pointer.previous_metadata_location else {
            return false;
        };
        previous
    };
    let [log] = metadata.metadata_log.as_slice() else {
        return false;
    };
    if metadata.format_version != 3
        || metadata.extra.contains_key("next-row-id")
        || effective.last_sequence_number != 1
        || effective.snapshot_id.is_some()
        || !pointer.refs.is_empty()
        || metadata.last_sequence_number != 1
        || metadata.current_snapshot_id.is_some()
        || !metadata.snapshots.is_empty()
        || !metadata.snapshot_log.is_empty()
        || !metadata.refs.is_empty()
        || &log.metadata_file != previous
    {
        return false;
    }

    // Follow only the published predecessor, never an arbitrary metadata-log URL.
    let Some((directory, _)) = path.rsplit_once('/') else {
        return false;
    };
    let Ok(previous_path) = resolve_metadata_path(previous, &ctx.tenant, &ctx.workspace) else {
        return false;
    };
    if previous_path == path
        || previous_path != format!("{directory}/00000-{}.metadata.json", pointer.table_uuid)
    {
        return false;
    }
    let Ok(previous_bytes) = storage.get_raw(&previous_path).await else {
        return false;
    };
    if serde_json::from_slice::<IcebergMetadata>(&previous_bytes).is_err() {
        return false;
    }
    let (Ok(mut before), Ok(after)) = (
        serde_json::from_slice::<Map<String, Value>>(&previous_bytes),
        serde_json::from_slice::<Map<String, Value>>(bytes),
    ) else {
        return false;
    };
    if before.get("format-version") != Some(&json!(2))
        || before.get("last-sequence-number") != Some(&json!(0))
        || before.get("last-updated-ms") != Some(&json!(log.timestamp_ms))
        || before.get("metadata-log") != Some(&json!([]))
    {
        return false;
    }

    // Require the exact metadata transition of an upgrade-only first commit.
    before.insert("format-version".into(), json!(3));
    before.insert("last-sequence-number".into(), json!(1));
    before.insert("last-updated-ms".into(), json!(metadata.last_updated_ms));
    before.insert("metadata-log".into(), json!([log]));
    before == after
}

// Append only absent, fixed fields to the original object so Serde still sees
// and rejects duplicate modeled keys instead of a map silently collapsing them.
fn append_fields<'a>(
    bytes: &[u8],
    fields: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> IcebergResult<Vec<u8>> {
    let mut object = bytes
        .trim_ascii()
        .strip_suffix(b"}")
        .ok_or_else(|| invalid_metadata("expected a metadata object"))?
        .to_vec();
    for (key, value) in fields {
        object.extend_from_slice(format!(",\"{key}\":{value}").as_bytes());
    }
    object.push(b'}');
    Ok(object)
}

fn invalid_metadata(err: impl Display) -> IcebergError {
    IcebergError::Internal {
        message: format!("Failed to parse table metadata: {err}"),
    }
}

#[cfg(test)]
#[path = "load_metadata_tests.rs"]
mod tests;
