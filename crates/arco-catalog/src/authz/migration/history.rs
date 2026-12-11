//! Catalog authority inputs. The legacy projection is authoritative only for
//! a legacy scope. A control/v1 scope is read from authenticated revisions.

use std::collections::BTreeMap;

use arco_core::{CatalogDomain, CatalogPaths, ScopedStorage};
use bytes::Bytes;
use serde::Serialize;

use super::{CatalogAuthorityKind, Object, ObjectRef, Type, invalid};
use crate::catalog_authority::migration_catalog_rows;
use crate::error::Result;
use crate::manifest::{
    CatalogDomainManifest, DomainManifestPointer, INITIAL_MANIFEST_ID, compute_manifest_hash,
    parse_manifest_id,
};
use crate::metastore::events::deterministic_hash;
use crate::parquet_util::{read_catalogs, read_namespaces, read_tables};
use crate::state::CatalogState;
use crate::state_store::{ArcoStateReader, ControlMvpPaths, ControlMvpStateStore, StateScope};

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
    genesis: bool,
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
    let (tokens, mut genesis) = store
        .migration_revisions(oldest_needed, MAX_REVISIONS)
        .await?;
    if tokens.is_empty() {
        return Ok(empty());
    }
    let mut revisions = Vec::new();
    for (token, at_ms) in tokens {
        let revision = Revision {
            id: token.authority_manifest_id().into(),
            sha256: format!("sha256:{}", token.manifest_witness()?),
            at_ms,
        };
        let read = async {
            let reader = store.read_at(token).await?;
            objects(migration_catalog_rows(reader.as_ref()).await?)
        };
        match read.await {
            Ok(objects) => revisions.push((revision, objects)),
            Err(error) if revisions.is_empty() => return Err(error),
            Err(_) => {
                genesis = false;
                break;
            }
        }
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
        genesis,
    })
}

fn empty() -> History {
    History {
        current: Objects::new(),
        head: None,
        revisions: Vec::new(),
        genesis: true,
    }
}

async fn legacy(storage: &ScopedStorage, oldest_needed: Option<i64>) -> Result<History> {
    let path = pointer_path(CatalogAuthorityKind::Legacy);
    let Some(pointer) = read_optional(storage, &path).await? else {
        if storage
            .head_raw(CatalogPaths::ROOT_MANIFEST)
            .await?
            .is_some()
        {
            return Err(invalid("legacy root exists without a catalog pointer"));
        }
        return Ok(empty());
    };
    let pointer: DomainManifestPointer = decode(&pointer)?;
    let (head, mut selected) =
        legacy_manifest(storage, &pointer.manifest_id, &pointer.manifest_path).await?;
    if pointer.epoch != selected.epoch {
        return Err(invalid("legacy pointer and manifest epochs disagree"));
    }
    let (current, authenticated) = legacy_objects(storage, &selected).await?;
    let mut history = History {
        current,
        head: Some(head.clone()),
        revisions: Vec::new(),
        genesis: false,
    };
    if !authenticated || oldest_needed.is_none() {
        return Ok(history);
    }
    let mut at_ms = head.at_ms;
    history.revisions.push((head, history.current.clone()));
    while oldest_needed.is_some_and(|lower| at_ms >= lower) {
        if selected.manifest_id == INITIAL_MANIFEST_ID
            && selected.snapshot_version == 0
            && selected.previous_manifest_path.is_none()
        {
            history.genesis = true;
            break;
        }
        let (Some(path), Some(expected)) =
            (&selected.previous_manifest_path, &selected.parent_hash)
        else {
            break;
        };
        let Some(id) = path
            .rsplit('/')
            .next()
            .and_then(|v| v.strip_suffix(".json"))
        else {
            break;
        };
        if history.revisions.len() == MAX_REVISIONS {
            break;
        }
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
        let Ok((objects, true)) = legacy_objects(storage, &parent).await else {
            break;
        };
        at_ms = revision.at_ms;
        history.revisions.push((revision, objects));
        selected = parent;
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
) -> Result<(Objects, bool)> {
    if manifest.snapshot_version == 0 {
        return Ok((Objects::new(), manifest.manifest_id == INITIAL_MANIFEST_ID));
    }
    let dir = manifest.snapshot_path.trim_end_matches('/');
    if !dir.starts_with("state/catalog/") {
        return Err(invalid(
            "legacy snapshot is outside the catalog state prefix",
        ));
    }
    let (catalogs, namespaces, tables) = tokio::try_join!(
        legacy_file(storage, manifest, dir, "catalogs.parquet"),
        legacy_file(storage, manifest, dir, "namespaces.parquet"),
        legacy_file(storage, manifest, dir, "tables.parquet"),
    )?;
    let state = CatalogState {
        catalogs: read_catalogs(&catalogs)?,
        namespaces: read_namespaces(&namespaces)?,
        tables: read_tables(&tables)?,
        ..CatalogState::empty()
    };
    Ok((objects(state)?, manifest.snapshot.is_some()))
}

async fn legacy_file(
    storage: &ScopedStorage,
    manifest: &CatalogDomainManifest,
    dir: &str,
    name: &str,
) -> Result<Bytes> {
    let bytes = storage.get_raw(&format!("{dir}/{name}")).await?;
    if let Some(info) = &manifest.snapshot {
        let mut files = info.files.iter().filter(|file| file.path == name);
        let witness = files.next();
        if info.path.trim_end_matches('/') != dir
            || info.version != manifest.snapshot_version
            || files.next().is_some()
            || !witness.is_some_and(|file| {
                file.byte_size == bytes.len() as u64
                    && compute_manifest_hash(&bytes) == format!("sha256:{}", file.checksum_sha256)
            })
        {
            return Err(invalid(format!(
                "legacy snapshot checksum or reference mismatch: {name}"
            )));
        }
    }
    Ok(bytes)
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
        let mut evidence = Vec::new();
        let mut within = None;
        for (revision, objects) in &self.revisions {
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
                    [(object, _)] => Ok((object.clone(), evidence)),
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

    pub(super) fn digest(&self) -> Result<String> {
        deterministic_hash(&self.current.iter().collect::<Vec<_>>())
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
