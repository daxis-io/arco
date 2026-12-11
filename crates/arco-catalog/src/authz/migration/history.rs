//! Catalog authority inputs. The legacy projection is authoritative only for
//! a legacy scope. A control/v1 scope is read from authenticated revisions.

use std::collections::{BTreeMap, BTreeSet};

use arco_core::{CatalogDomain, CatalogPaths, ScopedStorage};
use bytes::Bytes;
use serde::Serialize;

use super::{CatalogAuthorityKind, Object, ObjectRef, Type, invalid};
use crate::catalog_authority::migration_catalog_rows;
use crate::error::Result;
use crate::manifest::{
    CatalogDomainManifest, DomainManifestPointer, INITIAL_MANIFEST_ID, SnapshotInfo,
    compute_manifest_hash, parse_manifest_id,
};
use crate::metastore::events::deterministic_hash;
use crate::parquet_util::{read_catalogs, read_namespaces, read_tables};
use crate::state::CatalogState;
use crate::state_store::{
    ArcoStateReader, ControlMvpPaths, ControlMvpStateStore, StateScope, StateToken,
};

const MAX_REVISIONS: usize = 128;

#[derive(Debug, Clone, Serialize)]
pub(super) struct Revision {
    pub(super) id: String,
    pub(super) sha256: String,
    pub(super) at_ms: i64,
}

pub(super) type Objects = BTreeMap<ObjectRef, Object>;

pub(super) struct History {
    pub(super) current: Objects,
    pub(super) head: Option<Revision>,
    revisions: Vec<(Revision, Objects)>,
    chronology_suffix: Vec<Revision>,
    genesis: bool,
    timeline_complete: bool,
    pub(super) boundary: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Failure {
    Incomplete,
    SkewAmbiguous,
    AmbiguousName,
    NameNotFound,
}

pub(super) fn pointer_path(kind: CatalogAuthorityKind) -> String {
    match kind {
        CatalogAuthorityKind::Legacy => {
            CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog)
        }
        CatalogAuthorityKind::ControlV1 => ControlMvpPaths::new("catalog").current_pointer(),
    }
}

pub(super) async fn read(
    storage: &ScopedStorage,
    kind: CatalogAuthorityKind,
    oldest_needed: Option<i64>,
) -> Result<History> {
    match kind {
        CatalogAuthorityKind::Legacy => legacy(storage, oldest_needed).await,
        CatalogAuthorityKind::ControlV1 => control(storage, oldest_needed).await,
    }
}

async fn control(storage: &ScopedStorage, oldest_needed: Option<i64>) -> Result<History> {
    let scope = StateScope::from_authority_scope(storage.scope(), "catalog")?;
    let store = ControlMvpStateStore::new(storage.clone(), scope)?;
    let mut selected = store
        .migration_revisions(oldest_needed, MAX_REVISIONS)
        .await?;
    if selected.revisions.is_empty() {
        return Ok(missing_head());
    }
    let timeline_complete = selected.boundary != Some("retained_control_history_incomplete");
    let mut revisions = Vec::new();
    let mut chronology_suffix = Vec::new();
    for (token, at_ms) in selected.revisions {
        let revision = control_revision(&token, at_ms)?;
        if !chronology_suffix.is_empty() {
            chronology_suffix.push(revision);
            continue;
        }
        let read = async {
            let reader = store.read_at(token).await?;
            objects(migration_catalog_rows(reader.as_ref()).await?)
        };
        match read.await {
            Ok(objects) => revisions.push((revision, objects)),
            Err(error) if revisions.is_empty() => return Err(error),
            Err(_) => {
                selected.genesis = false;
                selected.boundary = Some("retained_catalog_rows_unavailable");
                chronology_suffix.push(revision);
            }
        }
    }
    for (token, stamp) in &selected.chronology_suffix {
        chronology_suffix.push(control_revision(token, *stamp)?);
    }
    let Some((head, current)) = revisions.first() else {
        return Err(invalid(
            "selected control/v1 catalog history returned no revision",
        ));
    };
    Ok(History {
        current: current.clone(),
        head: Some(head.clone()),
        revisions,
        chronology_suffix,
        genesis: selected.genesis,
        timeline_complete,
        boundary: selected.boundary,
    })
}

fn control_revision(token: &StateToken, at_ms: i64) -> Result<Revision> {
    Ok(Revision {
        id: token.authority_manifest_id().into(),
        sha256: format!("sha256:{}", token.manifest_witness()?),
        at_ms,
    })
}

fn missing_head() -> History {
    History {
        current: Objects::new(),
        head: None,
        revisions: Vec::new(),
        chronology_suffix: Vec::new(),
        genesis: false,
        timeline_complete: false,
        boundary: Some("catalog_authority_pointer_missing"),
    }
}

async fn legacy(storage: &ScopedStorage, oldest_needed: Option<i64>) -> Result<History> {
    let path = pointer_path(CatalogAuthorityKind::Legacy);
    let Some(pointer) = read_optional(storage, &path).await? else {
        return Ok(missing_head());
    };
    let pointer: DomainManifestPointer = decode(&pointer)?;
    let (head, mut selected) =
        legacy_manifest(storage, &pointer.manifest_id, &pointer.manifest_path).await?;
    if pointer.epoch != selected.epoch {
        return Err(invalid("legacy pointer and manifest epochs disagree"));
    }
    if selected.snapshot_version == 0 && pointer.parent_pointer_hash.is_some() {
        return Err(invalid("legacy genesis pointer claims a predecessor"));
    }
    let current = legacy_objects(storage, &selected).await?;
    let mut history = History {
        current,
        head: Some(head.clone()),
        revisions: Vec::new(),
        chronology_suffix: Vec::new(),
        genesis: false,
        timeline_complete: false,
        boundary: None,
    };
    if oldest_needed.is_none() {
        return Ok(history);
    }
    let mut at_ms = head.at_ms;
    history.revisions.push((head, history.current.clone()));
    for seen in 1..=MAX_REVISIONS {
        if selected.snapshot_version == 0 {
            history.timeline_complete = legacy_objects(storage, &selected).await.is_ok();
            history.genesis = history.timeline_complete;
            break;
        }
        let (Some(path), Some(expected)) =
            (&selected.previous_manifest_path, &selected.parent_hash)
        else {
            // An initial nonzero snapshot can anchor a later window. It does
            // not establish an empty catalog before that snapshot.
            history.timeline_complete = selected.snapshot_version == 1
                && selected.previous_manifest_path.is_none()
                && selected.parent_hash.is_none();
            break;
        };
        if seen == MAX_REVISIONS {
            break;
        }
        let Some(id) = path
            .rsplit('/')
            .next()
            .and_then(|v| v.strip_suffix(".json"))
        else {
            break;
        };
        let Ok((revision, parent)) = legacy_manifest(storage, id, path).await else {
            break;
        };
        if revision.sha256 != *expected
            || parent.manifest_id >= selected.manifest_id
            || revision.at_ms > at_ms
            || selected.validate_succession(&parent, expected).is_err()
        {
            break;
        }
        let needs_rows = oldest_needed.is_some_and(|lower| at_ms >= lower);
        at_ms = revision.at_ms;
        if needs_rows && history.boundary.is_none() {
            if let Ok(objects) = legacy_objects(storage, &parent).await {
                history.revisions.push((revision, objects));
            } else {
                history.boundary = Some("retained_catalog_rows_unavailable");
                history.chronology_suffix.push(revision);
            }
        } else {
            history.chronology_suffix.push(revision);
        }
        selected = parent;
    }
    if !history.timeline_complete {
        history.boundary = Some("retained_legacy_history_incomplete");
    }
    if history.boundary.is_some() {
        history.genesis = false;
    }
    Ok(history)
}

async fn legacy_manifest(
    storage: &ScopedStorage,
    id: &str,
    path: &str,
) -> Result<(Revision, CatalogDomainManifest)> {
    if parse_manifest_id(id).is_err()
        || path != CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, id)
    {
        return Err(invalid("legacy manifest reference is not canonical"));
    }
    let bytes = storage.get_raw(path).await?;
    let manifest: CatalogDomainManifest = decode(&bytes)?;
    if manifest.manifest_id != id {
        return Err(invalid("legacy manifest ID does not match its reference"));
    }
    let revision = Revision {
        id: id.into(),
        sha256: compute_manifest_hash(&bytes),
        at_ms: manifest.updated_at.timestamp_millis(),
    };
    Ok((revision, manifest))
}

async fn legacy_objects(
    storage: &ScopedStorage,
    manifest: &CatalogDomainManifest,
) -> Result<Objects> {
    let canonical = CatalogPaths::snapshot_dir(CatalogDomain::Catalog, manifest.snapshot_version);
    let dir = manifest.snapshot_path.trim_end_matches('/');
    if manifest.snapshot_version == 0 {
        if manifest.manifest_id != INITIAL_MANIFEST_ID
            || manifest.epoch != 0
            || manifest.snapshot_path != canonical
            || manifest.snapshot.is_some()
            || manifest.previous_manifest_path.is_some()
            || manifest.parent_hash.is_some()
            || manifest.watermark_event_id.is_some()
            || manifest.last_commit_id.is_some()
            || manifest.commit_ulid.is_some()
            || manifest.fencing_token.is_some()
            || manifest.writer_session_id.is_some()
        {
            return Err(invalid(
                "legacy catalog zero state is not the initial manifest",
            ));
        }
        return Ok(Objects::new());
    }
    let attempt = dir.strip_prefix(&format!("{canonical}attempts/"));
    if dir != canonical.trim_end_matches('/')
        && !attempt.is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return Err(invalid(
            "legacy snapshot path is not a catalog version or attempt directory",
        ));
    }
    // SnapshotInfo is optional for normal backward-readable catalog readers.
    // Authorization planning must not inventory bytes the manifest cannot authenticate.
    let info = manifest
        .snapshot
        .as_ref()
        .ok_or_else(|| invalid("legacy catalog snapshot has no checksum manifest"))?;
    let mut paths = BTreeSet::new();
    let mut totals = Some((0_u64, 0_u64));
    for file in &info.files {
        if !paths.insert(file.path.as_str())
            || file.checksum_sha256.len() != 64
            || !file
                .checksum_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid(
                "legacy snapshot has a duplicate file or missing checksum",
            ));
        }
        totals = totals.and_then(|(rows, bytes)| {
            Some((
                rows.checked_add(file.row_count)?,
                bytes.checked_add(file.byte_size)?,
            ))
        });
    }
    if info.path.trim_end_matches('/') != dir
        || info.version != manifest.snapshot_version
        || totals != Some((info.total_rows, info.total_bytes))
    {
        return Err(invalid(
            "legacy snapshot metadata disagrees with its manifest",
        ));
    }
    let (catalogs, namespaces, tables) = tokio::try_join!(
        legacy_file(storage, info, dir, "catalogs.parquet"),
        legacy_file(storage, info, dir, "namespaces.parquet"),
        legacy_file(storage, info, dir, "tables.parquet"),
    )?;
    let state = CatalogState {
        catalogs: checked_rows(&catalogs, read_catalogs)?,
        namespaces: checked_rows(&namespaces, read_namespaces)?,
        tables: checked_rows(&tables, read_tables)?,
        ..CatalogState::empty()
    };
    objects(state)
}

async fn legacy_file(
    storage: &ScopedStorage,
    info: &SnapshotInfo,
    dir: &str,
    name: &str,
) -> Result<(Bytes, u64)> {
    let file = info
        .files
        .iter()
        .find(|file| file.path == name)
        .ok_or_else(|| {
            invalid(format!(
                "legacy snapshot lacks an identity-file witness: {name}"
            ))
        })?;
    let bytes = storage.get_raw(&format!("{dir}/{name}")).await?;
    if file.byte_size != bytes.len() as u64
        || compute_manifest_hash(&bytes) != format!("sha256:{}", file.checksum_sha256)
    {
        return Err(invalid(format!(
            "legacy snapshot checksum or size mismatch: {name}"
        )));
    }
    Ok((bytes, file.row_count))
}

fn checked_rows<T>(file: &(Bytes, u64), read: fn(&Bytes) -> Result<Vec<T>>) -> Result<Vec<T>> {
    let rows = read(&file.0)?;
    if rows.len() as u64 != file.1 {
        return Err(invalid("legacy snapshot identity row count mismatch"));
    }
    Ok(rows)
}

fn objects(state: CatalogState) -> Result<Objects> {
    let mut objects = Objects::new();
    let rows = state
        .catalogs
        .into_iter()
        .map(|r| (Type::Catalog, r.id, r.name, None, r.owner_principal_id))
        .chain(state.namespaces.into_iter().map(|r| {
            (
                Type::Schema,
                r.id,
                r.name,
                r.catalog_id,
                r.owner_principal_id,
            )
        }))
        .chain(state.tables.into_iter().map(|r| {
            (
                Type::Table,
                r.id,
                r.name,
                Some(r.namespace_id),
                r.owner_principal_id,
            )
        }));
    for (kind, id, name, parent, owner) in rows {
        let key = ObjectRef::new(kind, &id);
        if id.is_empty()
            || name.is_empty()
            || objects
                .insert(
                    key,
                    Object {
                        name,
                        parent,
                        owner,
                    },
                )
                .is_some()
        {
            return Err(invalid(
                "catalog revision has an empty or duplicate object identity",
            ));
        }
    }
    Ok(objects)
}

impl History {
    pub(super) fn prove(
        &self,
        kind: Type,
        name: &str,
        lower: i64,
        upper: i64,
    ) -> std::result::Result<(ObjectRef, Vec<Revision>), Failure> {
        if !self.timeline_complete {
            return Err(Failure::Incomplete);
        }
        let mut evidence = Vec::new();
        let mut within = None;
        for (index, (revision, objects)) in self.revisions.iter().enumerate() {
            // Include all newer witnesses up to the selected base in the plan.
            evidence.push(revision.clone());
            if revision.at_ms > upper {
                continue;
            }
            let resolution = matching_names(objects, kind, name);
            if within
                .as_ref()
                .is_some_and(|previous| previous != &resolution)
            {
                return Err(Failure::SkewAmbiguous);
            }
            if revision.at_ms < lower {
                return match resolution.as_slice() {
                    [(object, _)] => {
                        evidence.extend(
                            self.revisions
                                .iter()
                                .skip(index + 1)
                                .map(|(revision, _)| revision)
                                .chain(&self.chronology_suffix)
                                .cloned(),
                        );
                        Ok((object.clone(), evidence))
                    }
                    [] => Err(Failure::NameNotFound),
                    _ => Err(Failure::AmbiguousName),
                };
            }
            within = Some(resolution);
        }
        if !self.genesis {
            Err(Failure::Incomplete)
        } else if within.as_ref().is_some_and(|matches| !matches.is_empty()) {
            Err(Failure::SkewAmbiguous)
        } else {
            Err(Failure::NameNotFound)
        }
    }

    pub(super) fn digest(&self) -> Result<Option<String>> {
        self.head
            .as_ref()
            .map(|_| deterministic_hash(&self.current.iter().collect::<Vec<_>>()))
            .transpose()
    }
}

// Parent IDs participate in the match, even if a reparent preserves the
// rendered name. We never synthesize a schema or a parent record.
pub(super) fn matching_names(
    objects: &Objects,
    kind: Type,
    name: &str,
) -> Vec<(ObjectRef, Vec<ObjectRef>)> {
    let mut matches = Vec::new();
    for (key, row) in objects.iter().filter(|(key, _)| key.kind == kind) {
        let Some((schema, tail, mut parents)) = (match kind {
            Type::Catalog if name == row.name => {
                matches.push((key.clone(), Vec::new()));
                None
            }
            Type::Schema => Some((row, None, Vec::new())),
            Type::Table => row.parent.as_ref().and_then(|id| {
                let parent = ObjectRef::new(Type::Schema, id);
                objects
                    .get(&parent)
                    .map(|schema| (schema, Some(row.name.as_str()), vec![parent]))
            }),
            _ => None,
        }) else {
            continue;
        };
        if schema.name.contains('.') || tail.is_some_and(|table| table.contains('.')) {
            continue;
        }
        let suffix = tail.map_or_else(
            || schema.name.clone(),
            |table| format!("{}.{table}", schema.name),
        );
        let matches_name = schema.parent.as_ref().map_or_else(
            || name == suffix || name == format!("default.{suffix}"),
            |id| {
                let catalog = ObjectRef::new(Type::Catalog, id);
                let qualified = objects.get(&catalog).is_some_and(|row| {
                    !row.name.contains('.') && name == format!("{}.{suffix}", row.name)
                });
                parents.push(catalog);
                qualified
            },
        );
        if matches_name {
            matches.push((key.clone(), parents));
        }
    }
    matches
}

pub(super) async fn read_optional(storage: &ScopedStorage, path: &str) -> Result<Option<Bytes>> {
    match storage.get_raw(path).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes)
        .map_err(|error| invalid(format!("invalid legacy catalog metadata: {error}")))
}
