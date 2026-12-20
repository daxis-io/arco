//! Read-only compatibility at the REST load boundary (ADR-047).

use std::collections::HashSet;
use std::fmt::Display;

use arco_core::ScopedStorage;
use iceberg::spec::TableMetadata as IcebergMetadata;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::paths::resolve_metadata_path;
use crate::pointer::{EffectivePointer, IcebergTablePointer};
use crate::types::{MetadataLogEntry, Snapshot, TableMetadata};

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
    let (mut metadata, used_defaults) = project_metadata(&bytes)?;
    if metadata.table_uuid.as_uuid() != &pointer.table_uuid {
        return Err(invalid_metadata("table UUID does not match its pointer"));
    }

    if !matches!(metadata.format_version, 1..=3) {
        return Err(invalid_metadata(format!(
            "unsupported format version {}",
            metadata.format_version
        )));
    }

    let recover_counter =
        metadata.format_version == 3 && validate_v3_lineage(&metadata, &bytes)?.is_none();
    if recover_counter {
        prove_legacy_v3_upgrade(storage, ctx, pointer, effective, &metadata).await?;
        metadata.extra.insert("next-row-id".into(), json!(0));
    }

    // The existing Arco wire model can carry fields that the strict writer
    // cannot use. Require upstream validation for newly readable F7 inputs.
    if used_defaults {
        if recover_counter {
            let normalized = append_fields(&bytes, [("next-row-id", "0")])?;
            serde_json::from_slice::<IcebergMetadata>(&normalized).map_err(invalid_metadata)?;
        } else {
            serde_json::from_slice::<IcebergMetadata>(&bytes).map_err(invalid_metadata)?;
        }
    }
    Ok(metadata)
}

fn project_metadata(bytes: &[u8]) -> IcebergResult<(TableMetadata, bool)> {
    if let Ok(metadata) = serde_json::from_slice::<TableMetadata>(bytes) {
        return Ok((metadata, false));
    }

    // F7: upstream omits empty collections and v1 has no sequence number.
    let raw: Map<String, Value> = serde_json::from_slice(bytes).map_err(invalid_metadata)?;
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
    let metadata = serde_json::from_slice(&normalized).map_err(invalid_metadata)?;
    Ok((metadata, true))
}

// Arco flattens unmodeled fields into a map. Decode lineage separately so
// Serde rejects duplicate keys before they can be collapsed by that map.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct V3LineageFields {
    next_row_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<V3RowRange>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct V3RowRange {
    first_row_id: Option<i64>,
    added_rows: Option<i64>,
}

fn validate_v3_lineage(metadata: &TableMetadata, bytes: &[u8]) -> IcebergResult<Option<i64>> {
    let fields: V3LineageFields = serde_json::from_slice(bytes).map_err(invalid_metadata)?;
    if fields.next_row_id.map_or_else(
        || metadata.extra.contains_key("next-row-id"),
        |value| value < 0,
    ) {
        return Err(invalid_metadata(
            "v3 next-row-id must be a nonnegative long",
        ));
    }

    if fields.snapshots.len() != metadata.snapshots.len() {
        return Err(invalid_metadata(
            "v3 lineage and snapshot projection disagree",
        ));
    }
    let mut assigned = Vec::new();
    let mut ids = HashSet::with_capacity(metadata.snapshots.len());
    for (snapshot, range) in metadata.snapshots.iter().zip(fields.snapshots) {
        if !ids.insert(snapshot.snapshot_id) {
            return Err(invalid_metadata("v3 metadata repeats a snapshot ID"));
        }
        match (range.first_row_id, range.added_rows) {
            // A load carries the recorded absence without attesting to snapshot provenance.
            (None, None) => {}
            (Some(first), Some(added)) if first >= 0 && added >= 0 => {
                let Some(end) = first
                    .checked_add(added)
                    .filter(|end| fields.next_row_id.is_some_and(|next| *end <= next))
                else {
                    return Err(invalid_row_range(snapshot));
                };
                if first < end {
                    assigned.push((first, end));
                }
            }
            _ => return Err(invalid_row_range(snapshot)),
        }
    }
    assigned.sort_unstable();
    if assigned
        .iter()
        .zip(assigned.iter().skip(1))
        .any(|((_, end), (next_start, _))| next_start < end)
    {
        return Err(invalid_metadata("v3 snapshot row ranges overlap"));
    }
    Ok(fields.next_row_id)
}

fn invalid_row_range(snapshot: &Snapshot) -> IcebergError {
    invalid_metadata(format!(
        "v3 snapshot {} has an invalid row range",
        snapshot.snapshot_id
    ))
}

async fn prove_legacy_v3_upgrade(
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    pointer: &IcebergTablePointer,
    effective: &EffectivePointer,
    head: &TableMetadata,
) -> IcebergResult<()> {
    // For a committed pending pointer, current still names the published base.
    let anchor = if effective.is_pending {
        Some(pointer.current_metadata_location.as_str())
    } else {
        pointer.previous_metadata_location.as_deref()
    };
    let (Some(anchor), Some(last)) = (anchor, head.metadata_log.last()) else {
        return Err(missing_v2_predecessor());
    };
    if last.metadata_file != anchor
        || effective.last_sequence_number != head.last_sequence_number
        || effective.snapshot_id != head.current_snapshot_id
    {
        return Err(missing_v2_predecessor());
    }

    let mut seen = HashSet::from([effective.metadata_location.as_str()]);
    if head
        .metadata_log
        .iter()
        .any(|entry| !seen.insert(&entry.metadata_file))
    {
        return Err(invalid_metadata(
            "v3 metadata history has a cycle or repeated location",
        ));
    }
    let Some((directory, head_name)) = effective.metadata_location.rsplit_once('/') else {
        return Err(missing_v2_predecessor());
    };
    let registered = format!("arco-registered-{}.metadata.json", pointer.table_uuid);
    if head_name == registered {
        return Err(missing_v2_predecessor());
    }
    let Some((parent, name)) = anchor.rsplit_once('/') else {
        return Err(missing_v2_predecessor());
    };
    // Create/register preserve a trailing slash in the table location; commits trim it.
    let table_location = head.location.trim_end_matches('/');
    let initial_create = format!("00000-{}.metadata.json", pointer.table_uuid);
    let initial_path = (name == registered || name == initial_create)
        && parent
            .strip_suffix("/metadata")
            .map(|base| base.trim_end_matches('/'))
            == Some(table_location)
        && directory.strip_suffix("/metadata") == Some(table_location);
    if (parent != directory && !initial_path) || !name.ends_with(".metadata.json") {
        return Err(invalid_metadata(
            "v3 metadata predecessor is outside its published directory",
        ));
    }

    let bytes = read_published_predecessor(storage, ctx, anchor).await?;
    let (previous, used_defaults) = project_metadata(&bytes)?;
    if previous.format_version != 2
        || previous.extra.contains_key("next-row-id")
        || previous.table_uuid != head.table_uuid
        || previous.location.trim_end_matches('/') != table_location
        || previous.last_updated_ms != last.timestamp_ms
        || (effective.is_pending && !matches_published_base(pointer, &previous, name == registered))
    {
        return Err(missing_v2_predecessor());
    }

    if used_defaults {
        serde_json::from_slice::<IcebergMetadata>(&bytes).map_err(invalid_metadata)?;
    }
    verify_legacy_upgrade(head, previous, last)
}

async fn read_published_predecessor(
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    location: &str,
) -> IcebergResult<bytes::Bytes> {
    let path = resolve_metadata_path(location, &ctx.tenant, &ctx.workspace)?;
    match storage.get_raw(&path).await {
        Ok(bytes) => Ok(bytes),
        Err(arco_core::error::Error::NotFound(_)) => Err(missing_v2_predecessor()),
        Err(err) => Err(IcebergError::Internal {
            message: format!("Failed to read the published Iceberg predecessor: {err}"),
        }),
    }
}

fn missing_v2_predecessor() -> IcebergError {
    invalid_metadata("v3 lineage requires a published v2 predecessor")
}

fn matches_published_base(
    pointer: &IcebergTablePointer,
    previous: &TableMetadata,
    is_registered: bool,
) -> bool {
    // Finalizing a transaction does not refresh the pointer's refs. Its base
    // hints must still be empty for an initial, snapshot-free metadata file.
    if previous.last_sequence_number == 0
        && previous.snapshots.is_empty()
        && !pointer.refs.is_empty()
    {
        return false;
    }
    if pointer.last_sequence_number == previous.last_sequence_number
        && pointer.current_snapshot_id == previous.current_snapshot_id
    {
        return true;
    }

    // Registration creates a pointer with empty snapshot hints even for populated imports.
    pointer.last_sequence_number == 0
        && pointer.current_snapshot_id.is_none()
        && pointer.previous_metadata_location.is_none()
        && pointer.refs.is_empty()
        && is_registered
}

fn verify_legacy_upgrade(
    current: &TableMetadata,
    mut previous: TableMetadata,
    log: &MetadataLogEntry,
) -> IcebergResult<()> {
    if previous.last_sequence_number.checked_add(1) != Some(current.last_sequence_number) {
        return Err(invalid_metadata(
            "historical v3 upgrade has an unexpected sequence number",
        ));
    }

    // Before #566 an upgrade-only commit copied the v2 document and appended one log entry.
    previous.format_version = 3;
    previous.last_sequence_number = current.last_sequence_number;
    previous.last_updated_ms = current.last_updated_ms;
    previous.metadata_log.push(log.clone());
    if serde_json::to_value(previous).map_err(invalid_metadata)?
        != serde_json::to_value(current).map_err(invalid_metadata)?
    {
        return Err(invalid_metadata(
            "historical v3 metadata differs from an upgrade-only commit",
        ));
    }
    Ok(())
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
