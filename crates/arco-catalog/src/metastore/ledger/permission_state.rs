//! Bounded replay state for indexed permission enforcement only.
//!
//! This projection is insufficient for catalog lookups, audit, or credential
//! vending. Its source is a verified ledger prefix, never a caller-supplied
//! permission decision. The caller verifies the digest selected by authority
//! before decoding and validates every subsequent ledger slot.

use std::borrow::Cow;
use std::io::{self, Write};

use arco_core::ControlPlaneScope;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::MetastoreLedgerWatermark;
use crate::error::{CatalogError, Result};
use crate::metastore::events::{LifecycleState, MetastoreEventScope};
use crate::metastore::replay::MetastoreState;

/// Maximum size of a complete encoded permission checkpoint, including the envelope.
pub const MAX_CHECKPOINT_BYTES: usize = 1024 * 1024;

/// Maximum combined rows to admit to the enforcing permission compiler.
pub const MAX_CHECKPOINT_ROWS: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint<'a> {
    version: u8,
    scope: MetastoreEventScope,
    allocation: Uuid,
    incarnation: u64,
    position: MetastoreLedgerWatermark,
    state: Cow<'a, MetastoreState>,
}

fn invalid(reason: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("permission checkpoint: {reason}"),
    }
}

/// Retains exactly the replay information needed for enforcing permissions.
///
/// Apply to a dedicated copy of the verified state. A later event replaces its
/// whole record, so dropping an inactive grant cannot resurrect it. Keep every
/// principal lifecycle and binding, including bindings that arrive first.
/// Table retirement is permanent. Even an inactive legacy TABLE must remain
/// visible to the compiler's overlapping-authority check.
pub fn compact(state: &mut MetastoreState) {
    state.event_scopes.clear();
    state.principal_names.clear();
    state.catalog_object_names.clear();
    state.storage_credentials.clear();
    state.workspace_bindings.clear();

    for row in state.principals.values_mut() {
        row.name = String::new();
        row.owner = String::new();
        row.updated_at_ms = 0;
        row.properties.clear();
    }
    state.grants.retain(|_, row| {
        row.owner = String::new();
        row.updated_at_ms = 0;
        row.properties.retain(|key, _| key == "grant_option");
        // Preserve identity_cut. A legacy compiler must reject such a grant.
        row.lifecycle_state == LifecycleState::Active
    });
    state.catalog_objects.retain(|_, row| {
        row.qualified_name = String::new();
        row.updated_at_ms = 0;
        row.properties.clear();
        row.lifecycle_state == LifecycleState::Active
            || row.object_type.eq_ignore_ascii_case("TABLE")
    });
    state.external_locations.retain(|_, row| {
        row.name = String::new();
        row.url = String::new();
        row.credential_id = String::new();
        row.updated_at_ms = 0;
        row.properties.clear();
        row.lifecycle_state == LifecycleState::Active
    });
    state.managed_roots.retain(|_, row| {
        row.name = String::new();
        row.workspace_id = String::new();
        row.url = String::new();
        row.updated_at_ms = 0;
        row.properties.clear();
        row.lifecycle_state == LifecycleState::Active
    });
}

// Enforce the limit while streaming, even for a single very large escaped
// string. A sizing pass discards bytes instead of allocating a second payload.
struct Limited<W> {
    output: W,
    remaining: usize,
}

impl<W: Write> Write for Limited<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("permission checkpoint byte limit"));
        }
        let written = self.output.write(bytes)?;
        self.remaining -= written;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

fn serialize<W: Write>(value: &impl Serialize, output: W) -> Result<W> {
    serialize_bounded(value, output, MAX_CHECKPOINT_BYTES)
}

fn serialize_bounded<W: Write>(value: &impl Serialize, output: W, remaining: usize) -> Result<W> {
    let mut writer = Limited { output, remaining };
    serde_json::to_writer(&mut writer, value)
        .map_err(|_| invalid("cannot encode within byte limit"))?;
    Ok(writer.output)
}

fn check_rows(state: &MetastoreState, limit: usize) -> Result<()> {
    let rows = state.principals.len()
        + state.principal_bindings.len()
        + state.grants.len()
        + state.catalog_objects.len()
        + state.table_securables.len()
        + state.external_locations.len()
        + state.managed_roots.len();
    if rows > limit {
        return Err(invalid("row limit exceeded"));
    }
    if !state.event_scopes.is_empty()
        || !state.catalog_object_names.is_empty()
        || !state.principal_names.is_empty()
        || !state.storage_credentials.is_empty()
        || !state.workspace_bindings.is_empty()
    {
        return Err(invalid("unexpected replay metadata"));
    }
    // Check the projection directly. Avoid cloning and re-compacting the
    // entire state on checkpoint writes or cold reads.
    if state.principal_bindings.keys().any(String::is_empty)
        || state
            .table_securables
            .iter()
            .any(|(key, row)| key.is_empty() || key != &row.table_id)
        || state.principals.iter().any(|(key, row)| {
            key.is_empty()
                || key != &row.principal_id
                || !row.name.is_empty()
                || !row.owner.is_empty()
                || row.updated_at_ms != 0
                || !row.properties.is_empty()
        })
        || state.grants.iter().any(|(key, row)| {
            key.is_empty()
                || key != &row.grant_id
                || row.lifecycle_state != LifecycleState::Active
                || !row.owner.is_empty()
                || row.updated_at_ms != 0
                || row.properties.keys().any(|name| name != "grant_option")
        })
        || state.catalog_objects.iter().any(|(key, row)| {
            key.is_empty()
                || key != &row.object_id
                || (row.lifecycle_state != LifecycleState::Active
                    && !row.object_type.eq_ignore_ascii_case("TABLE"))
                || !row.qualified_name.is_empty()
                || row.updated_at_ms != 0
                || !row.properties.is_empty()
        })
        || state.external_locations.iter().any(|(key, row)| {
            key.is_empty()
                || key != &row.location_id
                || row.lifecycle_state != LifecycleState::Active
                || !row.name.is_empty()
                || !row.url.is_empty()
                || !row.credential_id.is_empty()
                || row.updated_at_ms != 0
                || !row.properties.is_empty()
        })
        || state.managed_roots.iter().any(|(key, row)| {
            key.is_empty()
                || key != &row.root_id
                || row.lifecycle_state != LifecycleState::Active
                || !row.name.is_empty()
                || !row.url.is_empty()
                || !row.workspace_id.is_empty()
                || row.updated_at_ms != 0
                || !row.properties.is_empty()
        })
    {
        return Err(invalid("invalid row key or unprojected record"));
    }
    Ok(())
}

// A long backfill may cross a temporary peak before a later revocation.
// This scratch budget is never applied mid-tail on a serving request.
pub(super) fn check_backfill_size(state: &MetastoreState) -> Result<()> {
    check_rows(state, 2 * MAX_CHECKPOINT_ROWS)?;
    serialize_bounded(state, io::sink(), 2 * MAX_CHECKPOINT_BYTES)?;
    Ok(())
}

/// Checks row count and encoded body size after compaction.
///
/// # Errors
///
/// Rejects oversized state, non-projected indexes and inconsistent row keys.
pub fn check_size(state: &MetastoreState) -> Result<()> {
    check_rows(state, MAX_CHECKPOINT_ROWS)?;
    serialize(state, io::sink())?;
    Ok(())
}

/// Encodes a compacted permission projection at an exact ledger position.
///
/// # Errors
///
/// Rejects invalid bindings, unprojected state and checkpoints exceeding
/// either the row limit or the total encoded byte limit.
pub fn encode(
    scope: &ControlPlaneScope,
    allocation: Uuid,
    incarnation: u64,
    position: &MetastoreLedgerWatermark,
    state: &MetastoreState,
) -> Result<Bytes> {
    if scope.tenant_id().len() + scope.workspace_id().len() + scope.metastore_id().len()
        > MAX_CHECKPOINT_BYTES
        || incarnation == 0
        || position.sequence == 0
        || !(1..=128).contains(&position.event_id.len())
        || !position
            .event_id
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b'"' && b != b'\\')
        || state.ledger_watermark.as_deref() != Some(position.event_id.as_str())
    {
        return Err(invalid("invalid authority or watermark"));
    }
    check_rows(state, MAX_CHECKPOINT_ROWS)?;
    let checkpoint = Checkpoint {
        version: 1,
        scope: MetastoreEventScope::from_control_plane_scope(scope),
        allocation,
        incarnation,
        position: position.clone(),
        state: Cow::Borrowed(state),
    };
    serialize(&checkpoint, Vec::new()).map(Bytes::from)
}

/// Restores a verified checkpoint for a specific authority and ledger prefix.
///
/// # Errors
///
/// Rejects a different binding, oversized or malformed state, and any bytes
/// that differ from the canonical encoding, including duplicate map keys.
pub fn decode(
    scope: &ControlPlaneScope,
    allocation: Uuid,
    incarnation: u64,
    position: &MetastoreLedgerWatermark,
    bytes: &[u8],
) -> Result<MetastoreState> {
    if bytes.len() > MAX_CHECKPOINT_BYTES {
        return Err(invalid("byte limit exceeded"));
    }
    let checkpoint: Checkpoint<'_> =
        serde_json::from_slice(bytes).map_err(|_| invalid("malformed payload"))?;
    let state = checkpoint.state.into_owned();
    // Rebuild with the expected version and binding. This also rejects
    // omitted fields, alternate orderings and unknown nested fields.
    if encode(scope, allocation, incarnation, position, &state)?.as_ref() != bytes {
        return Err(invalid("noncanonical payload or binding mismatch"));
    }
    Ok(state)
}

#[cfg(test)]
mod tests;
