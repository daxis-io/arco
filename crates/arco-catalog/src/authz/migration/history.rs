//! Catalog authority inputs. The legacy projection is authoritative only for
//! a legacy scope. A control/v1 scope is read from authenticated revisions.

use std::collections::{BTreeMap, BTreeSet};

use arco_core::{CatalogDomain, CatalogPaths, ScopedStorage};
use bytes::Bytes;
use serde::Serialize;

use super::{CatalogAuthorityKind, Object, ObjectRef, Type, invalid};
use crate::authz::object_access::schema_object_id;
use crate::catalog_authority::migration_catalog_rows;
use crate::error::{CatalogError, Result};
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
const ROWS_UNAVAILABLE: &str = "retained_catalog_rows_unavailable";

#[derive(Debug, Clone, Serialize)]
pub(super) struct Revision {
    pub(super) id: String,
    pub(super) sha256: String,
    pub(super) at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    manifest_last_modified_ms: Option<i64>,
}

pub(super) type Objects = BTreeMap<ObjectRef, Object>;

#[derive(Debug, Clone, Serialize)]
pub(super) struct ChronologyBoundary {
    reason: &'static str,
    last_authenticated_manifest: Option<Revision>,
}

impl ChronologyBoundary {
    fn at(reason: &'static str, revision: &Revision) -> Self {
        Self {
            reason,
            last_authenticated_manifest: Some(revision.clone()),
        }
    }
}

pub(super) struct History {
    pub(super) current: Objects,
    pub(super) head: Option<Revision>,
    revisions: Vec<(Revision, Objects)>,
    chronology_suffix: Vec<Revision>,
    genesis: bool,
    terminal: bool,
    legacy_clock_skew_ms: Option<i64>,
    pub(super) chronology_boundary: Option<ChronologyBoundary>,
    pub(super) rows_unavailable_at: Option<Revision>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Failure {
    Incomplete(&'static str),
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
    clock_skew_ms: Option<i64>,
) -> Result<History> {
    match kind {
        CatalogAuthorityKind::Legacy => legacy(storage, oldest_needed.zip(clock_skew_ms)).await,
        CatalogAuthorityKind::ControlV1 => control(storage, oldest_needed).await,
    }
}

async fn control(storage: &ScopedStorage, oldest_needed: Option<i64>) -> Result<History> {
    let scope = StateScope::from_authority_scope(storage.scope(), "catalog")?;
    let store = ControlMvpStateStore::new(storage.clone(), scope)?;
    let selected = store
        .migration_revisions(oldest_needed, MAX_REVISIONS)
        .await?;
    if selected.revisions.is_empty() {
        return Ok(missing_head());
    }
    let mut revisions = Vec::new();
    let mut chronology_suffix = Vec::new();
    let mut rows_unavailable_at = None;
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
                rows_unavailable_at = Some(revision.clone());
                chronology_suffix.push(revision);
            }
        }
    }
    if let Some((token, stamp)) = selected.predecessor {
        chronology_suffix.push(control_revision(&token, stamp)?);
    }
    let Some((head, current)) = revisions.first() else {
        return Err(invalid(
            "selected control/v1 catalog history returned no revision",
        ));
    };
    let genesis = selected.genesis && rows_unavailable_at.is_none();
    let chronology_boundary = selected.boundary.map(|reason| {
        ChronologyBoundary::at(
            reason,
            chronology_suffix
                .last()
                .or_else(|| revisions.last().map(|(revision, _)| revision))
                .unwrap_or(head),
        )
    });
    Ok(History {
        current: current.clone(),
        head: Some(head.clone()),
        revisions,
        chronology_suffix,
        genesis,
        terminal: genesis || selected.restore,
        legacy_clock_skew_ms: None,
        chronology_boundary,
        rows_unavailable_at,
    })
}

fn control_revision(token: &StateToken, at_ms: i64) -> Result<Revision> {
    Ok(Revision {
        id: token.authority_manifest_id().into(),
        sha256: format!("sha256:{}", token.manifest_witness()?),
        at_ms,
        manifest_last_modified_ms: None,
    })
}

fn missing_head() -> History {
    History {
        current: Objects::new(),
        head: None,
        revisions: Vec::new(),
        chronology_suffix: Vec::new(),
        genesis: false,
        terminal: false,
        legacy_clock_skew_ms: None,
        chronology_boundary: Some(ChronologyBoundary {
            reason: "catalog_authority_pointer_missing",
            last_authenticated_manifest: None,
        }),
        rows_unavailable_at: None,
    }
}

async fn legacy(storage: &ScopedStorage, timing: Option<(i64, i64)>) -> Result<History> {
    let path = pointer_path(CatalogAuthorityKind::Legacy);
    let Some(pointer) = read_optional(storage, &path).await? else {
        return Ok(missing_head());
    };
    let pointer: DomainManifestPointer = decode(&pointer)?;
    let (head, mut selected) = legacy_manifest(
        storage,
        &pointer.manifest_id,
        &pointer.manifest_path,
        timing.is_some(),
    )
    .await?;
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
        terminal: false,
        legacy_clock_skew_ms: timing.map(|(_, margin)| margin),
        chronology_boundary: None,
        rows_unavailable_at: None,
    };
    let Some((lower, margin)) = timing else {
        return Ok(history);
    };
    let mut child_revision = head.clone();
    history.revisions.push((head, history.current.clone()));
    for seen in 1..=MAX_REVISIONS {
        if selected.snapshot_version == 0 {
            if legacy_objects(storage, &selected).await.is_ok() {
                history.terminal = true;
                history.genesis = history.rows_unavailable_at.is_none();
            } else {
                history.chronology_boundary =
                    Some(history.invalid_genesis_boundary(&child_revision));
            }
            break;
        }
        let incomplete =
            || ChronologyBoundary::at("retained_legacy_history_incomplete", &child_revision);
        let (Some(path), Some(expected)) =
            (&selected.previous_manifest_path, &selected.parent_hash)
        else {
            history.chronology_boundary = Some(incomplete());
            break;
        };
        if seen == MAX_REVISIONS {
            history.chronology_boundary = Some(ChronologyBoundary::at(
                "chronology_budget_exhausted",
                &child_revision,
            ));
            break;
        }
        let Ok((revision, parent)) = legacy_predecessor(storage, &selected, path, expected).await
        else {
            history.chronology_boundary = Some(incomplete());
            break;
        };
        if revision.at_ms > child_revision.at_ms {
            // The rejected parent is outside the proof prefix, even if it
            // declares genesis or would be the window base's look-behind.
            history.chronology_boundary = Some(ChronologyBoundary::at(
                "catalog_chronology_regressed",
                &child_revision,
            ));
            break;
        }
        if child_revision.landed_before(lower, margin) {
            history.chronology_suffix.push(revision);
            break;
        }
        let needs_rows = child_revision.at_ms >= lower;
        child_revision = revision.clone();
        if needs_rows && history.rows_unavailable_at.is_none() {
            if let Ok(objects) = legacy_objects(storage, &parent).await {
                history.revisions.push((revision, objects));
            } else {
                // An invalid zero-state manifest is diagnosed by the
                // terminal check rather than by a missing snapshot row.
                if parent.snapshot_version != 0 {
                    history.rows_unavailable_at = Some(revision.clone());
                }
                history.chronology_suffix.push(revision);
            }
        } else {
            history.chronology_suffix.push(revision);
        }
        selected = parent;
    }
    Ok(history)
}

async fn legacy_predecessor(
    storage: &ScopedStorage,
    child: &CatalogDomainManifest,
    path: &str,
    expected: &str,
) -> Result<(Revision, CatalogDomainManifest)> {
    let id = path
        .rsplit('/')
        .next()
        .and_then(|v| v.strip_suffix(".json"))
        .ok_or_else(|| invalid("legacy predecessor path is invalid"))?;
    let (revision, parent) = legacy_manifest(storage, id, path, true).await?;
    if revision.sha256 != expected
        || parent.manifest_id >= child.manifest_id
        || child.validate_succession(&parent, expected).is_err()
    {
        return Err(invalid("legacy predecessor disagrees with its child"));
    }
    Ok((revision, parent))
}

async fn legacy_manifest(
    storage: &ScopedStorage,
    id: &str,
    path: &str,
    witness_landing: bool,
) -> Result<(Revision, CatalogDomainManifest)> {
    if parse_manifest_id(id).is_err()
        || path != CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, id)
    {
        return Err(invalid("legacy manifest reference is not canonical"));
    }
    let before = if witness_landing {
        storage.head_raw(path).await?
    } else {
        None
    };
    let bytes = storage.get_raw(path).await?;
    let manifest_last_modified_ms = if let Some(meta) = before
        && !meta.version.is_empty()
        && let Some(landed) = meta.last_modified
    {
        if !storage.head_raw(path).await?.is_some_and(|after| {
            after.version == meta.version
                && after.last_modified == Some(landed)
                && after.size == meta.size
                && after.size == bytes.len() as u64
        }) {
            return Err(CatalogError::CasFailed {
                message: format!("legacy catalog manifest changed while reading: {path}"),
            });
        }
        Some(landed.timestamp_millis())
    } else {
        None
    };
    let manifest: CatalogDomainManifest = decode(&bytes)?;
    if manifest.manifest_id != id {
        return Err(invalid("legacy manifest ID does not match its reference"));
    }
    let revision = Revision {
        id: id.into(),
        sha256: compute_manifest_hash(&bytes),
        at_ms: manifest.updated_at.timestamp_millis(),
        manifest_last_modified_ms,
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

impl Revision {
    fn landed_before(&self, lower: i64, margin: i64) -> bool {
        self.manifest_last_modified_ms.is_some_and(|landed| {
            // A legacy publisher reads its visible parent before staging
            // this manifest, so that parent's publication precedes this put.
            let latest = landed.saturating_add(margin);
            landed > 0 && self.at_ms <= latest && latest < lower
        })
    }
}

impl History {
    fn invalid_genesis_boundary(&self, genesis: &Revision) -> ChronologyBoundary {
        ChronologyBoundary {
            reason: "retained_legacy_genesis_invalid",
            // Its checked bytes may witness a predecessor timestamp, but a
            // malformed zero-state declaration cannot anchor row history.
            last_authenticated_manifest: self
                .chronology_suffix
                .iter()
                .rev()
                .chain(self.revisions.iter().rev().map(|(revision, _)| revision))
                .find(|revision| revision.id != genesis.id)
                .cloned(),
        }
    }

    fn chronology_reason(&self) -> Option<&'static str> {
        self.chronology_boundary
            .as_ref()
            .map(|boundary| boundary.reason)
    }

    pub(super) fn boundary_reason(&self) -> Option<&'static str> {
        self.chronology_reason()
            .or_else(|| self.rows_unavailable_at.as_ref().map(|_| ROWS_UNAVAILABLE))
    }

    pub(super) fn prove(
        &self,
        kind: Type,
        name: &str,
        lower: i64,
        upper: i64,
    ) -> std::result::Result<(ObjectRef, Vec<Revision>), Failure> {
        if reads_as_escaped_id(kind, name) {
            return Err(Failure::AmbiguousName);
        }
        let (resolution, evidence) =
            self.prove_window(lower, upper, |objects| matching_names(objects, kind, name))?;
        match resolution.as_slice() {
            [(object, _)] => Ok((object.clone(), evidence)),
            [] => Err(Failure::NameNotFound),
            _ => Err(Failure::AmbiguousName),
        }
    }

    pub(super) fn proves_direct_id(&self, key: &ObjectRef, lower: i64, upper: i64) -> bool {
        self.prove_window(lower, upper, |objects| {
            (
                objects.contains_key(key),
                matching_names(objects, key.kind, &key.id),
            )
        })
        .is_ok_and(|((exists, names), _)| exists && names.is_empty())
    }

    fn prove_window<T: Default + Eq>(
        &self,
        lower: i64,
        upper: i64,
        resolve: impl Fn(&Objects) -> T,
    ) -> std::result::Result<(T, Vec<Revision>), Failure> {
        let reason = self.chronology_reason();
        let incomplete = Failure::Incomplete(reason.unwrap_or("incomplete_catalog_history"));
        let regressed = reason == Some("catalog_chronology_regressed");
        if regressed && self.legacy_clock_skew_ms.is_none() {
            // Control's timestamp proof depends on the writer's monotone
            // order. A row gap cannot hide evidence that order was violated.
            return Err(incomplete);
        }
        let mut evidence = Vec::new();
        let mut within = None;
        let mut skew_ambiguous = false;
        for (index, (revision, objects)) in self.revisions.iter().enumerate() {
            // Include all newer witnesses up to the selected base in the plan.
            evidence.push(revision.clone());
            if revision.at_ms > upper {
                continue;
            }
            let resolution = resolve(objects);
            skew_ambiguous |= within
                .as_ref()
                .is_some_and(|previous| previous != &resolution);
            if skew_ambiguous && !regressed {
                return Err(Failure::SkewAmbiguous);
            }
            if revision.at_ms < lower {
                let mut older = self
                    .revisions
                    .iter()
                    .skip(index + 1)
                    .map(|(revision, _)| revision)
                    .chain(&self.chronology_suffix);
                if let Some(margin) = self.legacy_clock_skew_ms {
                    if revision.landed_before(lower, margin)
                        && let Some(predecessor) = older.next()
                    {
                        evidence.push(predecessor.clone());
                    } else if self.terminal && !regressed {
                        evidence.extend(older.cloned());
                    } else {
                        return Err(incomplete);
                    }
                } else if let Some(predecessor) = older.next() {
                    evidence.push(predecessor.clone());
                } else if !self.terminal {
                    return Err(incomplete);
                }
                if skew_ambiguous {
                    return Err(Failure::SkewAmbiguous);
                }
                return Ok((resolution, evidence));
            }
            within = Some(resolution);
        }
        if !self.genesis || regressed {
            if self.window_needs_unavailable_rows(upper) {
                Err(Failure::Incomplete(ROWS_UNAVAILABLE))
            } else {
                Err(incomplete)
            }
        } else if within.is_some_and(|resolution| resolution != T::default()) {
            Err(Failure::SkewAmbiguous)
        } else {
            Err(Failure::NameNotFound)
        }
    }

    fn window_needs_unavailable_rows(&self, upper: i64) -> bool {
        // With no base in the loaded rows, comparison next needs the first
        // revision at or before the upper bound, either inside the window
        // or as its base. A metadata-only predecessor of an already loaded
        // base never reaches this search.
        self.rows_unavailable_at.is_some()
            && self
                .chronology_boundary
                .as_ref()
                .and_then(|boundary| boundary.last_authenticated_manifest.as_ref())
                .is_none_or(|last| last.at_ms <= upper)
            && self
                .chronology_suffix
                .iter()
                .any(|revision| revision.at_ms <= upper)
    }

    pub(super) fn digest(&self) -> Result<Option<String>> {
        self.head
            .as_ref()
            .map(|_| deterministic_hash(&self.current.iter().collect::<Vec<_>>()))
            .transpose()
    }
}

/// Whether a grant on `name` can mean two schemas: the one whose escaped ID it
/// is (see [`schema_object_id`]), or a namespace of that name without a catalog.
///
/// Which one exists at some time does not tell what the grant meant, so no
/// history proves a mapping. This looks only for the separator and not for a
/// valid escape: a name that merely contains it also goes to an operator.
pub(super) fn reads_as_escaped_id(kind: Type, name: &str) -> bool {
    match kind {
        Type::Schema => !name.contains('.') && name.contains("~~"),
        // A table name that starts with such a schema.
        Type::Table => name
            .split_once('.')
            .is_some_and(|(schema, _)| schema.contains("~~")),
        _ => false,
    }
}

// Every object that `name` can mean. A caller that picks one must first exclude
// `reads_as_escaped_id`.
//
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
        // A schema with a dot in its name or its catalog's is granted on by its
        // escaped ID alone.
        if kind == Type::Schema {
            let catalog = schema
                .parent
                .as_ref()
                .map(|id| ObjectRef::new(Type::Catalog, id));
            let catalog_name = catalog.as_ref().map_or(Some("default"), |catalog| {
                objects.get(catalog).map(|row| row.name.as_str())
            });
            if let Some(catalog_name) = catalog_name
                && (catalog_name.contains('.') || schema.name.contains('.'))
                && name == schema_object_id(catalog_name, &schema.name)
            {
                matches.push((key.clone(), catalog.into_iter().collect()));
                continue;
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_with_a_dot_is_found_only_by_its_escaped_id() {
        let row = |kind, id: &str, name: &str, parent: Option<&str>| {
            let object = Object {
                name: name.into(),
                parent: parent.map(Into::into),
                owner: None,
            };
            (ObjectRef::new(kind, id), object)
        };
        let objects = Objects::from([
            row(Type::Catalog, "c1", "a", None),
            row(Type::Catalog, "c2", "a.b", None),
            row(Type::Schema, "s1", "b.c", Some("c1")),
            row(Type::Schema, "s2", "c", Some("c2")),
            row(Type::Schema, "s3", "x.y", None),
            row(Type::Schema, "s4", "plain", Some("c1")),
        ]);
        for (name, expected) in [
            ("a~~b~1c", Some(("s1", Some("c1")))),
            ("a~1b~~c", Some(("s2", Some("c2")))),
            ("default~~x~1y", Some(("s3", None))),
            ("a.plain", Some(("s4", Some("c1")))),
            ("a~~plain", None),
            ("a.b.c", None),
            ("default.x.y", None),
        ] {
            let found = matching_names(&objects, Type::Schema, name);
            let found: Vec<_> = found
                .iter()
                .map(|(key, parents)| (key.id.as_str(), parents.first().map(|p| p.id.as_str())))
                .collect();
            assert_eq!(found, Vec::from_iter(expected), "{name}");
        }
    }

    #[test]
    fn control_prefix_does_not_attest_to_time_after_a_rejected_edge() {
        let target = ObjectRef::new(Type::Catalog, "catalog");
        let objects = Objects::from([(
            target,
            Object {
                name: "name".into(),
                parent: None,
                owner: None,
            },
        )]);
        let [head, base, missing_rows] = [30, 20, 10].map(|at_ms| {
            (
                Revision {
                    id: at_ms.to_string(),
                    sha256: "fixture".into(),
                    at_ms,
                    manifest_last_modified_ms: None,
                },
                objects.clone(),
            )
        });
        let mut history = History {
            current: objects,
            head: Some(head.0.clone()),
            revisions: vec![head, base],
            chronology_suffix: vec![missing_rows.0.clone()],
            genesis: false,
            terminal: false,
            legacy_clock_skew_ms: None,
            chronology_boundary: Some(ChronologyBoundary {
                reason: "retained_control_history_incomplete",
                last_authenticated_manifest: None,
            }),
            rows_unavailable_at: Some(missing_rows.0),
        };
        // A normal retention gap allows the writer's monotone ordering.
        assert!(history.prove(Type::Catalog, "name", 25, 28).is_ok());
        history.chronology_boundary = Some(ChronologyBoundary {
            reason: "catalog_chronology_regressed",
            last_authenticated_manifest: None,
        });
        // An observed regression defeats that assumption about older stamps.
        for (lower, upper) in [(25, 28), (15, 18), (5, 8)] {
            assert_eq!(
                history.prove(Type::Catalog, "name", lower, upper).err(),
                Some(Failure::Incomplete("catalog_chronology_regressed"))
            );
        }
    }
}
