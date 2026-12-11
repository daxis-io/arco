//! Read-only compatibility at the REST load boundary (ADR-047).

use std::collections::{HashMap, HashSet};
use std::fmt::Display;

use arco_core::ScopedStorage;
use iceberg::spec::TableMetadata as IcebergMetadata;
use serde_json::{Map, Value, json};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::paths::resolve_metadata_path;
use crate::pointer::{EffectivePointer, IcebergTablePointer};
use crate::types::{Snapshot, TableMetadata};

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

    match metadata.format_version {
        // Existing v1/v2 REST reads use Arco's model. Upstream validation is
        // required for newly readable F7 inputs, whose bytes the old model refused.
        1 | 2 if !used_defaults => {}
        1 | 2 => {
            serde_json::from_slice::<IcebergMetadata>(&bytes).map_err(invalid_metadata)?;
        }
        3 => {
            let missing_counter = !metadata.extra.contains_key("next-row-id");
            if !missing_counter {
                serde_json::from_slice::<IcebergMetadata>(&bytes).map_err(invalid_metadata)?;
            }

            let unassigned = validate_v3_lineage(&metadata, missing_counter)?;
            if missing_counter || !unassigned.is_empty() {
                let (previous, previous_upstream_readable) =
                    published_v2_predecessor(storage, ctx, pointer, effective, &path, &metadata)
                        .await?
                        .ok_or_else(|| {
                            invalid_metadata("v3 lineage requires a published v2 predecessor")
                        })?;
                verify_upgrade_snapshots(&unassigned, &previous.snapshots)?;
                if missing_counter {
                    // The old writer carried v2 fields through unchanged, including
                    // shapes Arco could serve that the upstream parser refuses.
                    verify_legacy_upgrade(&metadata, previous)?;
                    if previous_upstream_readable {
                        let normalized = append_fields(&bytes, [("next-row-id", "0")])?;
                        serde_json::from_slice::<IcebergMetadata>(&normalized)
                            .map_err(invalid_metadata)?;
                    }
                    metadata.extra.insert("next-row-id".into(), json!(0));
                }
            }
        }
        version => {
            return Err(invalid_metadata(format!(
                "unsupported format version {version}"
            )));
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

fn row_range(snapshot: &Snapshot) -> (Option<&Value>, Option<&Value>) {
    (
        snapshot.extra.get("first-row-id").filter(|v| !v.is_null()),
        snapshot.extra.get("added-rows").filter(|v| !v.is_null()),
    )
}

fn validate_v3_lineage(
    metadata: &TableMetadata,
    missing_counter: bool,
) -> IcebergResult<Vec<&Snapshot>> {
    let row_id = |value: &Value| value.as_i64().filter(|&id| id >= 0);
    let next = if missing_counter {
        0
    } else {
        metadata
            .extra
            .get("next-row-id")
            .and_then(row_id)
            .ok_or_else(|| invalid_metadata("v3 next-row-id must be a nonnegative long"))?
    };

    let mut unassigned = Vec::new();
    let mut ids = HashSet::with_capacity(metadata.snapshots.len());
    for snapshot in &metadata.snapshots {
        if !ids.insert(snapshot.snapshot_id) {
            return Err(invalid_metadata("v3 metadata repeats a snapshot ID"));
        }
        match row_range(snapshot) {
            (None, None) => unassigned.push(snapshot),
            (Some(first), Some(added))
                if !missing_counter
                    && row_id(first)
                        .zip(row_id(added))
                        .and_then(|(first, added)| first.checked_add(added))
                        .is_some_and(|end| end <= next) => {}
            _ => {
                return Err(invalid_metadata(format!(
                    "v3 snapshot {} has an invalid row range",
                    snapshot.snapshot_id
                )));
            }
        }
    }
    Ok(unassigned)
}

async fn published_v2_predecessor(
    storage: &ScopedStorage,
    ctx: &IcebergRequestContext,
    pointer: &IcebergTablePointer,
    effective: &EffectivePointer,
    path: &str,
    metadata: &TableMetadata,
) -> IcebergResult<Option<(TableMetadata, bool)>> {
    // For a committed pending pointer, current still names the published base.
    let previous = if effective.is_pending {
        Some(pointer.current_metadata_location.as_str())
    } else {
        pointer.previous_metadata_location.as_deref()
    };
    let (Some(previous), Some(log)) = (previous, metadata.metadata_log.last()) else {
        return Ok(None);
    };
    if log.metadata_file != previous
        || effective.last_sequence_number != metadata.last_sequence_number
        || effective.snapshot_id != metadata.current_snapshot_id
    {
        return Ok(None);
    }

    // The log must corroborate the pointer and cannot select a storage object.
    let previous_path = resolve_metadata_path(previous, &ctx.tenant, &ctx.workspace)?;
    let Some((directory, _)) = path.rsplit_once('/') else {
        return Ok(None);
    };
    if previous_path == path
        || previous_path.rsplit_once('/').map(|(dir, _)| dir) != Some(directory)
    {
        return Ok(None);
    }
    let bytes = match storage.get_raw(&previous_path).await {
        Ok(bytes) => bytes,
        Err(arco_core::error::Error::NotFound(_)) => return Ok(None),
        Err(err) => {
            return Err(IcebergError::Internal {
                message: format!("Failed to read the published Iceberg predecessor: {err}"),
            });
        }
    };
    let (previous, used_defaults) = project_metadata(&bytes)?;
    if previous.format_version != 2
        || previous.table_uuid != metadata.table_uuid
        || previous.location != metadata.location
        || previous.last_updated_ms != log.timestamp_ms
        || previous.extra.contains_key("next-row-id")
    {
        return Ok(None);
    }
    if effective.is_pending && !matches_published_base(pointer, &previous, &previous_path) {
        return Ok(None);
    }
    let strict = serde_json::from_slice::<IcebergMetadata>(&bytes);
    if used_defaults && let Err(err) = &strict {
        return Err(invalid_metadata(err));
    }
    Ok(Some((previous, strict.is_ok())))
}

fn matches_published_base(
    pointer: &IcebergTablePointer,
    previous: &TableMetadata,
    previous_path: &str,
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
        && previous_path.rsplit_once('/').is_some_and(|(_, name)| {
            name == format!("arco-registered-{}.metadata.json", pointer.table_uuid)
        })
}

fn verify_upgrade_snapshots(current: &[&Snapshot], previous: &[Snapshot]) -> IcebergResult<()> {
    let by_id: HashMap<_, _> = previous
        .iter()
        .map(|snapshot| (snapshot.snapshot_id, snapshot))
        .collect();
    if by_id.len() != previous.len() {
        return Err(invalid_metadata(
            "published v2 predecessor repeats a snapshot ID",
        ));
    }
    for snapshot in current {
        let Some(previous) = by_id.get(&snapshot.snapshot_id) else {
            return Err(invalid_metadata(format!(
                "v3 snapshot {} has no row range or v2 predecessor snapshot",
                snapshot.snapshot_id
            )));
        };
        // Older snapshots may encode absence explicitly as null.
        let mut before = (**previous).clone();
        let mut after = (**snapshot).clone();
        if row_range(&before) != (None, None) {
            return Err(invalid_metadata(
                "published v2 snapshot already has row lineage",
            ));
        }
        for key in ["first-row-id", "added-rows"] {
            before.extra.remove(key);
            after.extra.remove(key);
        }
        if serde_json::to_value(before).map_err(invalid_metadata)?
            != serde_json::to_value(after).map_err(invalid_metadata)?
        {
            return Err(invalid_metadata(format!(
                "v3 snapshot {} differs from its v2 predecessor",
                snapshot.snapshot_id
            )));
        }
    }
    Ok(())
}

fn verify_legacy_upgrade(
    current: &TableMetadata,
    mut previous: TableMetadata,
) -> IcebergResult<()> {
    let Some(log) = current.metadata_log.last() else {
        return Err(invalid_metadata(
            "historical v3 upgrade has no metadata log",
        ));
    };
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
