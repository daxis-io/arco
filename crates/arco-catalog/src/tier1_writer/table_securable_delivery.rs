//! Bounded off-request delivery from the pointer-selected legacy catalog history.

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_core::storage_keys::LedgerKey;
use arco_core::{AuthorityRoot, CatalogDomain, CatalogEvent, CatalogEventPayload, ScopedStorage};

use crate::authz::formats::require_new_format_writes;
use crate::catalog_authority::{CatalogAuthorityBindings, CatalogAuthorityKind};
use crate::error::{CatalogError, Result};
use crate::metastore::ledger::MetastoreLedger;
use crate::metastore::ledger::protocol::require_ledger_protocol;
use crate::metastore::projections::ProjectionRegistry;
use crate::metastore::publish::{
    MetastoreProjectionPublication, publish_current_metastore_projection,
};
use crate::parquet_util::{
    CatalogCommitEventWitness, CatalogCommitRecord, decode_catalog_commit_event_witnesses,
};
use crate::tier1_events::{
    CatalogDdlEvent, CatalogDdlEventV2, CatalogDdlEventV3, CatalogDdlEventV4, keeps_every_field,
};
use crate::{CatalogWriter, Tier1Writer};

use super::{SelectedCatalogCommitHistoryAvailability, SelectedCatalogTransactionPublication};

const CURSOR_PATH: &str = "admin/table-securable-retirement/v3/cursor.json";
const PREVIOUS_CURSOR_PATHS: [&str; 2] = [
    "admin/table-securable-retirement/v1/cursor.json",
    "admin/table-securable-retirement/v2/cursor.json",
];
const MAX_EVENTS: usize = 32;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    scope: String,
    snapshot_version: usize,
    manifest_id: String,
    witness: CatalogCommitEventWitness,
}

/// Progress made by one maintenance invocation.
#[derive(Debug, Default, Serialize)]
pub struct DeliveryReport {
    /// Selected event envelopes consumed, including events outside this lifecycle.
    pub examined: usize,
    /// Selected drop events reconciled and covered by publication.
    pub retired: usize,
    /// Witnessed Parquet registrations deferred pending a format immutability contract.
    pub deferred_registrations: usize,
    /// Selected table updates whose resulting format is Parquet.
    pub parquet_updates: usize,
    /// Selected table updates whose resulting format is outside this delivery contract.
    pub non_parquet_updates: usize,
    /// Non-Parquet registrations outside this delivery contract.
    pub unsupported_registrations: usize,
    /// This run left witnesses in its selected snapshot, or observed a different
    /// selected snapshot during its final check.
    pub more: bool,
}

/// Examines up to `max_events` selected catalog events and delivers witnessed drop recovery.
///
/// Registration stays deferred until the legacy serving writers enforce a format
/// transition contract. This retirement cursor is independent of future registration progress.
///
/// The caller must use the serving deployment's authority bindings and operator storage
/// credentials. The job starts at genesis and requires complete witnessed commit coverage.
/// It reuses the existing snapshot history read and metastore projection publisher, whose
/// work scales with their respective retained histories. The bound limits source event reads,
/// delivery attempts, and projection publications per run.
///
/// # Errors
///
/// Rejects unsupported scopes or authority formats, incomplete selected history, and
/// overlapping TABLE authorities. Retry a storage, append, publication, or cursor CAS failure
/// by rerunning the same scope with no caller-supplied event IDs.
pub async fn deliver_selected_table_securables(
    storage: &ScopedStorage,
    bindings: &CatalogAuthorityBindings,
    max_events: usize,
) -> Result<DeliveryReport> {
    if !(1..=MAX_EVENTS).contains(&max_events) {
        return Err(CatalogError::Validation {
            message: format!(
                "table securable delivery requires an event limit of 1..={MAX_EVENTS}"
            ),
        });
    }
    if !matches!(storage.scope().root(), AuthorityRoot::Workspace { .. })
        || bindings.resolve_root(storage.tenant_id(), storage.scope().root())
            != CatalogAuthorityKind::Legacy
    {
        return Err(CatalogError::UnsupportedOperation {
            message: "table securable delivery requires legacy workspace-alias authority".into(),
        });
    }
    // Also for a run that finds nothing to deliver or only moves its cursor.
    MetastoreLedger::new(storage.clone())?
        .require_publication()
        .await?;
    require_new_format_writes(storage).await?;
    require_ledger_protocol(storage).await?;

    let (cursor, mut precondition) = load_cursor(storage).await?;
    let tier1 = Tier1Writer::new(storage.clone());
    let history = match tier1.load_selected_catalog_commit_history().await? {
        SelectedCatalogCommitHistoryAvailability::Available(history) => history,
        SelectedCatalogCommitHistoryAvailability::Unpublished if cursor.is_none() => {
            return empty_catalog_report(storage).await;
        }
        _ => return Err(history_gap("selected commit history is unavailable")),
    };
    validate_history_coverage(&history)?;
    if history.commits.is_empty() && cursor.is_none() {
        return empty_catalog_report(storage).await;
    }
    let start = cursor.as_ref().map_or(1, |cursor| cursor.snapshot_version);
    if start == 0 || (cursor.is_some() && start > history.commits.len()) {
        return Err(history_gap("cursor revision is outside selected history"));
    }

    let mut report = DeliveryReport::default();
    let writer = CatalogWriter::new(storage.clone());
    // Commit witnesses sort by ID within each revision. The catalog publisher
    // admits events above the preceding revision's watermark.
    let mut previous_id = cursor
        .as_ref()
        .map(|cursor| cursor.witness.event_id.clone());
    for (index, commit) in history.commits.iter().enumerate().skip(start - 1) {
        let revision = index + 1;
        let (manifest_id, witnesses) = selected_commit_witnesses(commit, revision)?;
        let offset = resume_offset(cursor.as_ref(), revision, manifest_id, &witnesses)?;

        for witness in witnesses.into_iter().skip(offset) {
            if previous_id
                .as_ref()
                .is_some_and(|id| *id >= witness.event_id)
            {
                return Err(history_gap("selected event order regressed or repeated"));
            }
            let bytes = read_witnessed_event(&tier1, &history, commit, &witness).await?;
            recover_event(
                &writer,
                &witness,
                &bytes,
                u64::try_from(commit.snapshot_version)
                    .map_err(|_| history_gap("invalid selected snapshot revision"))?,
                &mut report,
            )
            .await?;
            previous_id = Some(witness.event_id.clone());
            precondition = save_cursor(
                storage,
                precondition,
                &Cursor {
                    scope: storage.scope().prefix().clone(),
                    snapshot_version: revision,
                    manifest_id: manifest_id.to_owned(),
                    witness,
                },
            )
            .await?;
            report.examined += 1;
            if report.examined == max_events {
                if previous_id.as_deref() != commit.watermark_event_id.as_deref()
                    || revision < history.commits.len()
                {
                    report.more = true;
                    return Ok(report);
                }
                break;
            }
        }
    }
    let (current, _) = tier1.load_selected_catalog_manifest().await?;
    let scanned = &history.current.value;
    report.more = current.value.snapshot_version != scanned.snapshot_version
        || current.value.snapshot_path != scanned.snapshot_path
        || current.value.watermark_event_id != scanned.watermark_event_id;
    Ok(report)
}

async fn empty_catalog_report(storage: &ScopedStorage) -> Result<DeliveryReport> {
    for path in PREVIOUS_CURSOR_PATHS {
        if storage.head_raw(path).await?.is_some() {
            return Err(history_gap(
                "prior retirement cursor requires selected history for replay",
            ));
        }
    }
    Ok(DeliveryReport::default())
}

fn validate_history_coverage(history: &super::SelectedCatalogCommitHistory) -> Result<()> {
    let head = &history.current.value;
    if u64::try_from(history.commits.len()).ok() != Some(head.snapshot_version)
        || history
            .commits
            .last()
            .and_then(|commit| commit.watermark_event_id.as_deref())
            != head.watermark_event_id.as_deref()
    {
        return Err(history_gap(
            "selected commit history does not cover genesis through the head",
        ));
    }
    Ok(())
}

fn selected_commit_witnesses(
    commit: &CatalogCommitRecord,
    revision: usize,
) -> Result<(&str, Vec<CatalogCommitEventWitness>)> {
    if i64::try_from(revision).ok() != Some(commit.snapshot_version) {
        return Err(history_gap(format!("missing selected revision {revision}")));
    }
    let manifest_id = commit
        .manifest_id
        .as_deref()
        .ok_or_else(|| history_gap(format!("revision {revision} lacks a manifest witness")))?;
    let encoded = commit
        .event_witnesses_json
        .as_deref()
        .ok_or_else(|| history_gap(format!("revision {revision} lacks event witnesses")))?;
    let witnesses = decode_catalog_commit_event_witnesses(encoded)?;
    if commit.watermark_event_id.as_deref() != witnesses.last().map(|w| w.event_id.as_str()) {
        return Err(history_gap(format!(
            "revision {revision} witness watermark diverges"
        )));
    }
    Ok((manifest_id, witnesses))
}

fn resume_offset(
    cursor: Option<&Cursor>,
    revision: usize,
    manifest_id: &str,
    witnesses: &[CatalogCommitEventWitness],
) -> Result<usize> {
    let Some(cursor) = cursor.filter(|cursor| revision == cursor.snapshot_version) else {
        return Ok(0);
    };
    if cursor.manifest_id != manifest_id {
        return Err(history_gap("cursor's selected manifest changed"));
    }
    witnesses
        .iter()
        .position(|witness| *witness == cursor.witness)
        .map(|position| position + 1)
        .ok_or_else(|| history_gap("cursor event witness is no longer selected"))
}

async fn read_witnessed_event(
    tier1: &Tier1Writer,
    history: &super::SelectedCatalogCommitHistory,
    commit: &CatalogCommitRecord,
    witness: &CatalogCommitEventWitness,
) -> Result<Bytes> {
    let path = LedgerKey::event(CatalogDomain::Catalog, &witness.event_id);
    let bytes = tier1
        .storage
        .get_raw(path.as_ref())
        .await
        .map_err(|error| match error {
            arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. } => {
                history_gap(format!("selected event {} is missing", witness.event_id))
            }
            other => other.into(),
        })?;
    if !matches!(
        tier1
            .validate_selected_catalog_event_commit(&bytes, history, commit, witness)
            .await?,
        SelectedCatalogTransactionPublication::Published(_)
    ) {
        return Err(history_gap("selected event lacks an immutable publication"));
    }
    Ok(bytes)
}

async fn recover_event(
    writer: &CatalogWriter,
    witness: &CatalogCommitEventWitness,
    bytes: &[u8],
    revision: u64,
    report: &mut DeliveryReport,
) -> Result<()> {
    match decode_ddl(bytes)? {
        Some(CatalogDdlEvent::TableRegistered { table, .. }) => {
            if table.format.as_deref() == Some("parquet") {
                report.deferred_registrations += 1;
            } else {
                report.unsupported_registrations += 1;
            }
        }
        Some(CatalogDdlEvent::TableUpdated { table }) => {
            if table.format.as_deref() == Some("parquet") {
                report.parquet_updates += 1;
            } else {
                report.non_parquet_updates += 1;
            }
        }
        Some(CatalogDdlEvent::TableDropped { table_id, .. }) => {
            writer
                .recover_witnessed_table_drop(table_id, witness.event_id.parse()?, revision)
                .await?;
            // Publish on retries even when the UUID is already retired in the ledger.
            if publish_current_metastore_projection(
                writer.storage(),
                &ProjectionRegistry::default(),
            )
            .await?
                == MetastoreProjectionPublication::EmptyLedger
            {
                return Err(history_gap("reconciled drop has no metastore watermark"));
            }
            report.retired += 1;
        }
        Some(
            CatalogDdlEvent::NamespaceCreated { .. }
            | CatalogDdlEvent::NamespaceUpdated { .. }
            | CatalogDdlEvent::NamespaceDeleted { .. }
            | CatalogDdlEvent::TableRenamed { .. },
        )
        | None => {}
    }
    Ok(())
}

fn invalid_ddl(error: &serde_json::Error) -> CatalogError {
    CatalogError::Serialization {
        message: format!("invalid selected catalog DDL: {error}"),
    }
}

fn decode_ddl(bytes: &[u8]) -> Result<Option<CatalogDdlEvent>> {
    let raw = serde_json::from_slice(bytes).map_err(|error| invalid_ddl(&error))?;
    let envelope: CatalogEvent<Value> = decode_known_fields(&raw)?;
    envelope.validate()?;
    if envelope.event_type != CatalogDdlEvent::EVENT_TYPE {
        return Err(history_gap("unsupported selected event type"));
    }
    let payload = &envelope.payload;
    match envelope.event_version {
        CatalogDdlEvent::EVENT_VERSION => decode_known_fields(payload).map(Some),
        CatalogDdlEventV2::EVENT_VERSION => match decode_known_fields(payload)? {
            CatalogDdlEventV2::CatalogCreated { .. } => Ok(None),
        },
        CatalogDdlEventV3::EVENT_VERSION => match decode_known_fields(payload)? {
            // The catalog-delete event only removes an empty parent. Force
            // deletes publish each table drop as a distinct v1 witness.
            CatalogDdlEventV3::CatalogUpdated { .. } | CatalogDdlEventV3::CatalogDeleted { .. } => {
                Ok(None)
            }
        },
        CatalogDdlEventV4::EVENT_VERSION => match decode_known_fields(payload)? {
            CatalogDdlEventV4::CatalogRenamed { .. }
            | CatalogDdlEventV4::NamespaceRenamed { .. } => Ok(None),
        },
        version => Err(history_gap(format!(
            "unsupported selected DDL version {version}"
        ))),
    }
}

fn decode_known_fields<T: DeserializeOwned + Serialize>(payload: &Value) -> Result<T> {
    let decoded = T::deserialize(payload).map_err(|error| invalid_ddl(&error))?;
    let known = serde_json::to_value(&decoded).map_err(|error| invalid_ddl(&error))?;
    if !keeps_every_field(payload, &known) {
        return Err(history_gap("unsupported selected DDL fields or values"));
    }
    Ok(decoded)
}

async fn load_cursor(storage: &ScopedStorage) -> Result<(Option<Cursor>, WritePrecondition)> {
    let Some(meta) = storage.head_raw(CURSOR_PATH).await? else {
        return Ok((None, WritePrecondition::DoesNotExist));
    };
    if meta.size == 0 || meta.size > 4096 {
        return Err(history_gap("cursor has an invalid size"));
    }
    let bytes = storage.get_range(CURSOR_PATH, 0..meta.size).await?;
    // The scope's cursor only moves forward, so a stable version brackets this read.
    if storage
        .head_raw(CURSOR_PATH)
        .await?
        .as_ref()
        .map(|meta| meta.version.as_str())
        != Some(meta.version.as_str())
        || u64::try_from(bytes.len()).ok() != Some(meta.size)
    {
        return Err(CatalogError::CasFailed {
            message: "table securable delivery cursor changed during read".into(),
        });
    }
    let cursor: Cursor =
        serde_json::from_slice(&bytes).map_err(|_| history_gap("cursor is invalid"))?;
    if cursor.scope != storage.scope().prefix() {
        return Err(history_gap("cursor belongs to a different scope"));
    }
    Ok((
        Some(cursor),
        WritePrecondition::MatchesVersion(meta.version),
    ))
}

async fn save_cursor(
    storage: &ScopedStorage,
    precondition: WritePrecondition,
    cursor: &Cursor,
) -> Result<WritePrecondition> {
    let bytes = serde_json::to_vec(cursor).map_err(|error| CatalogError::Serialization {
        message: format!("table securable delivery cursor cannot be encoded: {error}"),
    })?;
    match storage
        .put_raw(CURSOR_PATH, Bytes::from(bytes), precondition)
        .await?
    {
        WriteResult::Success { version } => Ok(WritePrecondition::MatchesVersion(version)),
        WriteResult::PreconditionFailed { .. } => Err(CatalogError::CasFailed {
            message: "table securable delivery cursor advanced concurrently".into(),
        }),
    }
}

fn history_gap(message: impl std::fmt::Display) -> CatalogError {
    CatalogError::InvariantViolation {
        message: format!("table_securable_history_unavailable: {message}"),
    }
}
