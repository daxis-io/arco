//! Read-only evidence for a witnessed Legacy managed Delta drop.

use arco_core::storage_keys::StateKey;
use arco_core::{AuthorityRoot, CatalogDomain, CatalogPaths, DeltaPaths, EventId, ScopedStorage};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    ManagedDeltaPlacement, ManagedDeltaStorage, PLACEMENT_VERSION, load_placement,
    placement_marker, placement_path,
};
use crate::authz::formats::{FormatAccess, load_format_gate};
use crate::managed_delta_holds::load::load_hold_set;
use crate::managed_delta_holds::time::current_reading;
use crate::managed_delta_snapshot;
use crate::manifest::{
    CatalogDomainManifest, DomainManifestPointer, compute_manifest_hash, parse_manifest_id,
};
use crate::metastore::events::LifecycleState;
use crate::metastore::publish::load_published_storage_governance;
use crate::parquet_util::{
    TableRecord, decode_catalog_commit_event_witnesses, read_commits, read_tables,
};
use crate::retention_coordination::settled_epoch_version;
use crate::storage_governance::PathAuthorityKind;
use crate::workspace_io_budget::WorkspaceIoBudget;
use crate::workspace_snapshot::{RetentionStatus, RetentionTarget, retention_pin_latest_path};
use crate::{
    CatalogAuthorityBindings, CatalogAuthorityKind, CatalogDdlEvent, CatalogError, Table,
    Tier1Writer,
};

/// Advisory observations for a dropped table incarnation, tied to a selected catalog cut.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetirementEvidence {
    /// Immutable catalog event that witnessed the drop.
    pub drop_event_id: EventId,
    /// Catalog snapshot version at which the drop committed.
    pub drop_snapshot_version: u64,
    /// Manifest selected by the commit row that witnessed the drop.
    pub drop_manifest_id: String,
    /// Selected manifest under which the table ID was checked for absence.
    pub catalog_manifest_id: String,
    /// Digest of the selected immutable manifest bytes.
    pub catalog_manifest_hash: String,
    /// Snapshot version of the selected manifest.
    pub catalog_snapshot_version: u64,
    /// Tenant of the catalog and placement.
    pub tenant_id: String,
    /// Workspace of the catalog and placement.
    pub workspace_id: String,
    /// Verified immutable placement for the dropped ID, including the original allocation intent.
    pub placement: ManagedDeltaPlacement,
    /// Observed lifecycle of the placement's exact managed root.
    pub root_state: LifecycleState,
    /// Published governance ledger watermark used for the root observation.
    pub governance_watermark: String,
    /// Time used to evaluate the selected reader pin deadlines.
    pub evaluated_at: DateTime<Utc>,
    /// Observations scoped to the co-located retention metadata.
    pub holds: HoldObservations,
}

/// Retirement questions outside the proof supplied by this API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnresolvedRetirementEvidence {
    /// Analytical readers and writers have not been accounted for.
    AnalyticalReadersAndWriters,
    /// Previously vended access has not been accounted for.
    OutstandingVendedAccess,
    /// Rollback and restore protection and their retention window have not been established.
    RollbackAndRestoreWindow,
    /// The evidence carries no deletion authority.
    NoDeletionAuthority,
}

impl RetirementEvidence {
    /// Returns the unresolved questions for every evidence report, including after root revocation.
    #[must_use]
    pub const fn unresolved(&self) -> [UnresolvedRetirementEvidence; 4] {
        use UnresolvedRetirementEvidence::{
            AnalyticalReadersAndWriters, NoDeletionAuthority, OutstandingVendedAccess,
            RollbackAndRestoreWindow,
        };
        [
            AnalyticalReadersAndWriters,
            OutstandingVendedAccess,
            RollbackAndRestoreWindow,
            NoDeletionAuthority,
        ]
    }
}

/// A selected managed Delta reader hold observed for the exact placed table.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObservedReaderHold {
    /// Selected retention pin ID, or the ID of a hold in the workspace's hold set.
    pub pin_id: String,
    /// Exclusive deadline of the selected hold.
    pub retained_until: DateTime<Utc>,
}

/// Observations of co-located pin metadata. An empty observation proves nothing about readers.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum HoldObservations {
    /// The analytical root and catalog metadata have different storage bindings.
    SeparateStorage,
    /// The scan could not be fenced at a stable, settled retention epoch.
    Incomplete,
    /// Positive observations from a bounded metadata scan at a separate retention revision.
    /// Listing can omit selectors. The revision is an observation fence, not a completeness
    /// guarantee or a transaction shared with the catalog, governance or analytical storage.
    AtRetentionRevision {
        /// Storage version of the settled retention mutation record.
        revision: String,
        /// Verified active holds returned by the scan, ordered by pin ID.
        active: Vec<ObservedReaderHold>,
        /// Generation of the workspace's hold set, also when it holds nothing for this table.
        /// `None` in a workspace that never enrolled.
        hold_set_generation: Option<u64>,
    },
}

/// A refusal to produce retirement evidence.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RetirementEvidenceError {
    /// Only Legacy workspace catalog authority is supported.
    #[error("managed Delta retirement evidence requires Legacy workspace catalog authority")]
    UnsupportedAuthority,
    /// The event was missing, unselected, corrupt, or its retained publication expired.
    #[error("selected drop witness unavailable: {0}")]
    WitnessUnavailable(#[source] CatalogError),
    /// The selected event payload does not describe a table drop.
    #[error("selected catalog event is not a table drop")]
    NotTableDrop,
    /// The selected drop has a malformed table incarnation ID.
    #[error("selected drop witness has an invalid table ID")]
    InvalidTableId,
    /// The observed catalog selection changed while collecting evidence.
    #[error("catalog selection changed during retirement evidence collection")]
    CatalogChanged,
    /// The table ID is still registered at the selected catalog cut.
    #[error("the witnessed table ID is still registered")]
    TableStillRegistered,
    /// The retained catalog history cannot prove the table's state before the drop.
    #[error("pre-drop catalog snapshot unavailable or invalid: {0}")]
    PriorSnapshot(#[source] CatalogError),
    /// The drop does not match a placement-backed managed Delta registration.
    #[error("the selected drop does not witness a placement-backed managed Delta table")]
    NotPlacedManagedDelta,
    /// The managed Delta registration has no retained immutable placement.
    #[error("the witnessed table has no immutable placement")]
    MissingPlacement,
    /// The immutable placement is invalid, changed or disagrees with the witness or scope.
    #[error("managed Delta placement is corrupt, changed or out of scope")]
    InvalidPlacement,
    /// The published root does not match the approved placement and binding.
    #[error("the placement's managed root does not match published workspace governance")]
    RootBindingMismatch,
    /// Required catalog or storage-governance metadata could not be read or validated.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
}

/// Collects advisory evidence for a committed Legacy managed Delta table drop.
///
/// Use the deployment's catalog bindings, exact workspace storage and approved analytical root.
/// The event ID is the sole table selector. The call reads metadata only and never opens or reads
/// Delta data or logs, vends access, acquires retention authority or grants deletion authority.
/// The configured analytical URI is verified against the placement and governance. The
/// deployment supplies the analytical adapter binding. Provider-side identity is unverified.
/// Governance and hold observations have their own revisions. A successful report is scoped to
/// the catalog cut observed during the call and has no guarantee of currentness after return.
///
/// # Errors
///
/// Fails closed on unsupported authority, unverifiable drop/placement/root evidence, a registered
/// table ID or a changed catalog selector. Unavailable hold observations are qualified in the report.
pub async fn collect_retirement_evidence(
    bindings: &CatalogAuthorityBindings,
    catalog: &ScopedStorage,
    approved_root: &ManagedDeltaStorage,
    drop_event_id: EventId,
    evaluated_at: DateTime<Utc>,
) -> Result<RetirementEvidence, RetirementEvidenceError> {
    use RetirementEvidenceError as Refusal;

    if !matches!(catalog.scope().root(), AuthorityRoot::Workspace { .. })
        || bindings.resolve_root(catalog.tenant_id(), catalog.scope().root())
            != CatalogAuthorityKind::Legacy
    {
        return Err(Refusal::UnsupportedAuthority);
    }
    load_format_gate(catalog, FormatAccess::Read).await?;
    let pointer_path = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
    let pointer = catalog
        .head_raw(&pointer_path)
        .await
        .map_err(CatalogError::from)?
        .ok_or_else(|| invalid("Legacy catalog pointer is missing"))?;
    let selected: DomainManifestPointer = serde_json::from_slice(
        &catalog
            .get_raw(&pointer_path)
            .await
            .map_err(CatalogError::from)?,
    )
    .map_err(CatalogError::storage)?;
    let (cut, cut_hash) = manifest_at(catalog, &selected.manifest_path).await?;
    if selected.manifest_id != cut.manifest_id || selected.epoch != cut.epoch {
        return Err(invalid("Legacy catalog pointer and selected manifest diverge").into());
    }

    let (drop_manifest_id, drop_snapshot_version, placement) =
        witnessed_placement(catalog, approved_root, &cut, drop_event_id).await?;
    let id = placement.table_id;
    let (root_state, governance_watermark) =
        observe_root(catalog, approved_root, &placement).await?;
    let holds = if approved_root.scoped_storage(catalog)?.same_root(catalog) {
        observe_holds(catalog, id, evaluated_at)
            .await
            .unwrap_or(HoldObservations::Incomplete)
    } else {
        HoldObservations::SeparateStorage
    };

    let (_, current_hash) = manifest_at(catalog, &selected.manifest_path).await?;
    if cut_hash != current_hash
        || catalog
            .head_raw(&pointer_path)
            .await
            .map_err(CatalogError::from)?
            .is_none_or(|current| current.version != pointer.version)
    {
        return Err(Refusal::CatalogChanged);
    }
    Ok(RetirementEvidence {
        drop_event_id,
        drop_snapshot_version,
        drop_manifest_id,
        catalog_manifest_id: cut.manifest_id,
        catalog_manifest_hash: cut_hash,
        catalog_snapshot_version: cut.snapshot_version,
        tenant_id: catalog.tenant_id().to_owned(),
        workspace_id: catalog.workspace_id().to_owned(),
        placement,
        root_state,
        governance_watermark,
        evaluated_at,
        holds,
    })
}

fn invalid(message: impl Into<String>) -> CatalogError {
    CatalogError::InvariantViolation {
        message: message.into(),
    }
}

async fn manifest_at(
    catalog: &ScopedStorage,
    path: &str,
) -> crate::Result<(CatalogDomainManifest, String)> {
    let manifest_id = path
        .rsplit('/')
        .next()
        .and_then(|file| file.strip_suffix(".json"))
        .ok_or_else(|| invalid("noncanonical Legacy catalog manifest path"))?;
    parse_manifest_id(manifest_id).map_err(invalid)?;
    if CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, manifest_id) != path {
        return Err(invalid("noncanonical Legacy catalog manifest path"));
    }
    let bytes = catalog.get_raw(path).await?;
    let manifest: CatalogDomainManifest =
        serde_json::from_slice(&bytes).map_err(CatalogError::storage)?;
    if manifest.manifest_id != manifest_id {
        return Err(invalid("Legacy catalog manifest path and ID diverge"));
    }
    let snapshot_dir = StateKey::snapshot_dir(CatalogDomain::Catalog, manifest.snapshot_version);
    if !manifest.snapshot_path.starts_with(snapshot_dir.as_ref()) {
        return Err(invalid(
            "Legacy catalog snapshot is outside its version directory",
        ));
    }
    ScopedStorage::validate_path(&manifest.snapshot_path)?;
    Ok((manifest, compute_manifest_hash(&bytes)))
}

async fn witnessed_placement(
    catalog: &ScopedStorage,
    approved_root: &ManagedDeltaStorage,
    cut: &CatalogDomainManifest,
    drop_event_id: EventId,
) -> Result<(String, u64, ManagedDeltaPlacement), RetirementEvidenceError> {
    use RetirementEvidenceError as Refusal;

    let (ddl, drop_snapshot_version) = Tier1Writer::new(catalog.clone())
        .selected_table_ddl(drop_event_id)
        .await
        .map_err(Refusal::WitnessUnavailable)?;
    let CatalogDdlEvent::TableDropped {
        table_id,
        namespace_id,
        table_name,
    } = ddl
    else {
        return Err(Refusal::NotTableDrop);
    };
    let id = Uuid::parse_str(&table_id).map_err(|_| Refusal::InvalidTableId)?;
    if id.to_string() != table_id {
        return Err(Refusal::InvalidTableId);
    }
    if table_at(catalog, cut, id).await?.is_some() {
        return Err(Refusal::TableStillRegistered);
    }

    let drop_manifest_id = witness_manifest(catalog, cut, drop_event_id, drop_snapshot_version)
        .await
        .map_err(Refusal::WitnessUnavailable)?;
    let before = before_drop(
        catalog,
        cut.clone(),
        &drop_manifest_id,
        drop_snapshot_version,
    )
    .await
    .map_err(Refusal::PriorSnapshot)?;
    let row = table_at(catalog, &before, id)
        .await
        .map_err(Refusal::PriorSnapshot)?
        .filter(|row| {
            row.id == table_id && row.namespace_id == namespace_id && row.name == table_name
        })
        .ok_or(Refusal::NotPlacedManagedDelta)?;
    let table = Table::try_from(row).map_err(Refusal::PriorSnapshot)?;
    if placement_marker(&table) != Some(PLACEMENT_VERSION)
        || table.table_type.as_deref() != Some("MANAGED")
        || table.format.as_deref() != Some("delta")
    {
        return Err(Refusal::NotPlacedManagedDelta);
    }
    let placement = verified_placement(catalog, approved_root, &table, id).await?;
    Ok((drop_manifest_id, drop_snapshot_version, placement))
}

// Bind the witness already verified by selected_table_ddl to this exact cut's commit file.
async fn witness_manifest(
    catalog: &ScopedStorage,
    cut: &CatalogDomainManifest,
    event_id: EventId,
    drop_version: u64,
) -> crate::Result<String> {
    let (bytes, row_count) = snapshot_file(catalog, cut, "commits.parquet").await?;
    let commits = read_commits(&bytes)?;
    if commits.len() as u64 != row_count {
        return Err(invalid(
            "selected catalog commit history failed its snapshot row count",
        ));
    }
    let id = event_id.to_string();
    let mut selected = None;
    for commit in commits {
        if u64::try_from(commit.snapshot_version).ok() != Some(drop_version) {
            continue;
        }
        let Some(witnesses) = commit.event_witnesses_json.as_deref() else {
            continue;
        };
        if decode_catalog_commit_event_witnesses(witnesses)?
            .iter()
            .any(|witness| witness.event_id == id)
        {
            let manifest_id = commit
                .manifest_id
                .ok_or_else(|| invalid("selected drop commit lacks an immutable manifest"))?;
            if selected.replace(manifest_id).is_some() {
                return Err(invalid("selected cut contains duplicate drop witnesses"));
            }
        }
    }
    selected.ok_or_else(|| invalid("observed catalog cut does not select the drop witness"))
}

async fn before_drop(
    catalog: &ScopedStorage,
    mut child: CatalogDomainManifest,
    drop_manifest_id: &str,
    drop_version: u64,
) -> crate::Result<CatalogDomainManifest> {
    while child.snapshot_version >= drop_version {
        let path = child.previous_manifest_path.as_deref().ok_or_else(|| {
            invalid("selected catalog history does not reach the drop predecessor")
        })?;
        let (parent, hash) = manifest_at(catalog, path).await?;
        if child.parent_hash.as_deref() != Some(hash.as_str())
            || parent.manifest_id >= child.manifest_id
        {
            return Err(invalid(
                "selected catalog history has an invalid predecessor link",
            ));
        }
        child.validate_succession(&parent, &hash).map_err(invalid)?;
        if child.manifest_id == drop_manifest_id {
            if child.snapshot_version != drop_version || parent.snapshot_version >= drop_version {
                return Err(invalid(
                    "witnessed manifest has an invalid predecessor revision",
                ));
            }
            return Ok(parent);
        }
        child = parent;
    }
    Err(invalid(
        "selected catalog history does not contain the witnessed drop manifest",
    ))
}

async fn table_at(
    catalog: &ScopedStorage,
    manifest: &CatalogDomainManifest,
    id: Uuid,
) -> crate::Result<Option<TableRecord>> {
    let (bytes, row_count) = snapshot_file(catalog, manifest, "tables.parquet").await?;
    let rows = read_tables(&bytes)?;
    if rows.len() as u64 != row_count {
        return Err(invalid(
            "Legacy catalog tables file failed its snapshot row count",
        ));
    }
    let mut hits = rows
        .into_iter()
        .filter(|row| Uuid::parse_str(&row.id) == Ok(id));
    let hit = hits.next();
    if hits.next().is_some() {
        return Err(invalid(
            "Legacy catalog tables file contains duplicate witnessed IDs",
        ));
    }
    Ok(hit)
}

async fn snapshot_file(
    catalog: &ScopedStorage,
    manifest: &CatalogDomainManifest,
    name: &str,
) -> crate::Result<(Bytes, u64)> {
    let metadata = manifest
        .snapshot
        .as_ref()
        .filter(|snapshot| {
            snapshot.version == manifest.snapshot_version && snapshot.path == manifest.snapshot_path
        })
        .ok_or_else(|| invalid("missing or inconsistent Legacy catalog snapshot metadata"))?;
    let mut files = metadata.files.iter().filter(|file| file.path == name);
    let file = files
        .next()
        .filter(|_| files.next().is_none())
        .ok_or_else(|| {
            invalid(format!(
                "Legacy catalog snapshot must name exactly one {name} file"
            ))
        })?;
    let path = StateKey::snapshot_file_in_dir(&manifest.snapshot_path, &file.path);
    let bytes = catalog.get_raw(path.as_ref()).await?;
    if bytes.len() as u64 != file.byte_size
        || hex::encode(Sha256::digest(&bytes)) != file.checksum_sha256
    {
        return Err(invalid(format!(
            "Legacy catalog {name} failed its snapshot checksum"
        )));
    }
    Ok((bytes, file.row_count))
}

async fn verified_placement(
    catalog: &ScopedStorage,
    root: &ManagedDeltaStorage,
    table: &Table,
    id: Uuid,
) -> Result<ManagedDeltaPlacement, RetirementEvidenceError> {
    use RetirementEvidenceError as Refusal;

    let path = placement_path(id);
    let start = catalog
        .head_raw(&path)
        .await
        .map_err(CatalogError::from)?
        .ok_or(Refusal::MissingPlacement)?;
    let placement = load_placement(catalog, id)
        .await
        .map_err(|error| match error {
            CatalogError::RequestFailed { .. } | CatalogError::NotFound { .. } => {
                Refusal::InvalidPlacement
            }
            error => Refusal::Catalog(error),
        })?
        .ok_or(Refusal::InvalidPlacement)?;
    if placement.table_id != id
        || placement.tenant != catalog.tenant_id()
        || placement.workspace != catalog.workspace_id()
        || placement.approved_root != root.root_uri()
        || placement.location != root.table_uri(catalog, id)
        || table.location.as_deref() != Some(placement.location.as_str())
        || placement.schema_digest != ManagedDeltaPlacement::schema_digest()
        || placement.allocation.validate().is_err()
        || catalog
            .head_raw(&path)
            .await
            .map_err(CatalogError::from)?
            .is_none_or(|end| end.version != start.version)
    {
        return Err(Refusal::InvalidPlacement);
    }
    Ok(placement)
}

async fn observe_root(
    catalog: &ScopedStorage,
    approved_root: &ManagedDeltaStorage,
    placement: &ManagedDeltaPlacement,
) -> Result<(LifecycleState, String), RetirementEvidenceError> {
    use RetirementEvidenceError as Refusal;

    let governance = load_published_storage_governance(catalog).await?;
    let root = governance
        .state
        .get_managed_root(&placement.managed_root_id)
        .filter(|root| {
            root.workspace_id == catalog.workspace_id()
                && root.path.canonical_uri() == approved_root.workspace_uri(catalog)
        })
        .ok_or(Refusal::RootBindingMismatch)?;
    match (
        root.lifecycle_state,
        governance
            .state
            .authority_for_path(catalog.workspace_id(), &placement.location),
    ) {
        (LifecycleState::Active, Ok(decision))
            if decision.authority_kind == PathAuthorityKind::ManagedRoot
                && decision.object_id == root.root_id => {}
        (
            LifecycleState::Deleted | LifecycleState::Disabled,
            Err(CatalogError::NotFound { entity, .. }),
        ) if entity == "path_authority" => {}
        _ => return Err(Refusal::RootBindingMismatch),
    }
    Ok((root.lifecycle_state, governance.ledger_watermark))
}

async fn observe_holds(
    catalog: &ScopedStorage,
    id: Uuid,
    now: DateTime<Utc>,
) -> crate::Result<HoldObservations> {
    let mut budget = WorkspaceIoBudget::new();
    let revision = settled_epoch_version(catalog, &mut budget).await?;
    let table_prefix = format!("{}/", DeltaPaths::legacy(id).table_root());
    let mut active = Vec::new();
    let hold_set = load_hold_set(catalog, &mut budget).await?;
    if let Some(hold_set) = &hold_set {
        for hold in hold_set.live_holds(current_reading()) {
            let paths = hold_set.source_paths(hold, catalog)?;
            if paths.iter().any(|path| path.starts_with(&table_prefix)) {
                let deadline = i64::try_from(hold.deadline_ms).ok();
                active.push(ObservedReaderHold {
                    pin_id: hold.hold_id.clone(),
                    retained_until: deadline
                        .and_then(DateTime::from_timestamp_millis)
                        .ok_or_else(|| invalid("hold deadline is out of range"))?,
                });
            }
        }
    }
    let mut cursor = None;
    loop {
        let page = budget
            .list_page(catalog, "retention/pins/", cursor.as_deref(), 256)
            .await?;
        for object in page.objects {
            let Some(pin_id) = object
                .path
                .strip_prefix("retention/pins/")
                .and_then(|suffix| suffix.strip_suffix("/latest.json"))
            else {
                continue;
            };
            if retention_pin_latest_path(pin_id)? != object.path {
                return Err(invalid("noncanonical retention pin selector"));
            }
            let (initial, latest) = budget.read_pin(catalog, pin_id).await?;
            if matches!(
                latest.target(),
                RetentionTarget::ManagedDeltaSnapshot { .. }
            ) && latest.created_at() <= now
                && latest.status_at(now)? == RetentionStatus::Active
            {
                let (paths, _) =
                    managed_delta_snapshot::protection(catalog, &initial, &latest, &mut budget)
                        .await?;
                if paths.iter().any(|path| path.starts_with(&table_prefix)) {
                    active.push(ObservedReaderHold {
                        pin_id: pin_id.to_owned(),
                        retained_until: latest.retained_until(),
                    });
                }
            }
        }
        cursor = page.next_start_after;
        if cursor.is_none() {
            break;
        }
    }
    if settled_epoch_version(catalog, &mut budget).await? != revision {
        return Err(invalid(
            "retention revision changed during hold observation",
        ));
    }
    active.sort_by(|a, b| a.pin_id.cmp(&b.pin_id));
    Ok(HoldObservations::AtRetentionRevision {
        revision,
        active,
        hold_set_generation: hold_set.map(|hold_set| hold_set.witness.generation),
    })
}

#[cfg(test)]
mod tests;
