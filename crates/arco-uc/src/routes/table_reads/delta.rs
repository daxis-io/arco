//! Admits an append-only Delta log prefix and passes its original bytes to the reader.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::credential_vending::{CredentialOperation, DEFAULT_CREDENTIAL_TTL};
use arco_catalog::managed_delta::{PLACEMENT_PROPERTY, TABLE_COLUMNS, resolve_analytical_storage};
use arco_catalog::managed_delta_snapshot::{
    R2ReaderHoldProfile, retain_verified_snapshot, supports_reader_holds,
};
use arco_catalog::storage_governance::{PathDecision, path_normalization::GovernedPath};
use arco_catalog::{Column, Table};
use arco_core::canonical_json::to_canonical_bytes;
use arco_core::managed_delta_snapshot::{ManagedDeltaSnapshotObject, ManagedDeltaSnapshotRef};
use arco_core::storage::{ObjectMeta, StorageBackend as _};
use arco_core::{DeltaPaths, ScopedStorage, TableFormat};
use arco_delta::coordinator::MAX_PINNED_DELTA_VERSION;
use arco_delta::{DeltaCommitCoordinator, DeltaError};
use arrow::datatypes::DataType;
use axum::response::Response;
use base64::Engine as _;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::{
    MAX_TABLE_READ_BYTES, RequestCatalog, UnityCatalogError, UnityCatalogResult,
    dataset_descriptor_response, is_lowercase_sha256, json_response, preflight_parquet_footer,
    sha256_hex, table_fingerprint, table_read_conflict, table_read_storage_error,
};
use crate::audit;
use crate::context::UnityCatalogRequestContext;
use crate::routes::common::{map_catalog_error, scoped_storage};
use crate::routes::credentials::{
    AuthorizedCredentialPath, authorize_path_access, authorize_table_access,
};
use crate::state::UnityCatalogState;

mod range;

pub use range::preview_routes;

pub use range::{
    DeltaObjectRangeRequest, VerifiedDeltaRangeSnapshot, prepare_delta_range_snapshot,
};

const MAX_LOG_BYTES: u64 = 256 * 1024;
const MAX_DATA_FILES: usize = 32;
const MAX_COLUMNS: usize = 128;
const MAX_DATA_NAME_STEM_BYTES: usize = 120;
const READ_TIMEOUT: Duration = Duration::from_secs(15);
const CONTENT_SHA256_TAG: &str = "arco.content.sha256";

/// Checks a proposed data file against the owner-finalized append-only Delta head.
///
/// The caller must condition the commit on the same Delta version.
///
/// # Errors
///
/// Rejects unsupported log history, a changed log object, or an incompatible file.
pub async fn validate_native_delta_append(
    coordinator: &DeltaCommitCoordinator,
    storage: &ScopedStorage,
    paths: &DeltaPaths,
    version: i64,
    file_name: &str,
    bytes: &Bytes,
) -> UnityCatalogResult<()> {
    let digests = coordinator
        .pinned_log_digests(version)
        .await
        .map_err(coordinator_error)?;
    let mut log = AppendLog::default();
    for (index, digest) in (0..=version).zip(digests) {
        let path = paths
            .delta_log_json(index)
            .map_err(|err| table_read_storage_error(&err))?;
        let meta = storage
            .head_raw(&path)
            .await
            .map_err(|err| table_read_storage_error(&err))?
            .filter(|meta| meta.size > 0 && meta.size <= MAX_LOG_BYTES)
            .ok_or_else(unsupported_log)?;
        let entry = storage
            .get_range(&path, 0..meta.size)
            .await
            .map_err(|err| table_read_storage_error(&err))?;
        if sha256_hex(&entry) != digest {
            return Err(changed_object());
        }
        log.admit(&entry, index == 0)?;
    }
    log.admit_add(Add {
        path: file_name.to_owned(),
        size: bytes.len() as u64,
        data_change: true,
        partition_values: Map::new(),
        _modification_time: 0,
        tags: BTreeMap::from([(CONTENT_SHA256_TAG.to_owned(), sha256_hex(bytes))]),
    })?;
    preflight_parquet_footer(bytes)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
        .map_err(|_| bad_request("native_delta_invalid_parquet"))?;
    let fields = &log.metadata.ok_or_else(unsupported_log)?.fields;
    let staged = reader.schema().fields();
    if fields.len() != staged.len()
        || !fields.iter().zip(staged).all(|(table, file)| {
            compatible_parquet_type(&table.kind, file.data_type())
                && &table.name == file.name()
                && (table.nullable || !file.is_nullable())
        })
    {
        return Err(bad_request("native_delta_parquet_schema_mismatch"));
    }
    Ok(())
}

fn compatible_parquet_type(kind: &str, data_type: &DataType) -> bool {
    matches!(
        (kind, data_type),
        ("date", DataType::Date32)
            // Parquet 60 restores the Arrow duration hint on a Parquet long.
            | ("long", DataType::Int64 | DataType::Duration(_))
            | ("integer", DataType::Int32)
            | ("string", DataType::Utf8 | DataType::LargeUtf8)
            | ("boolean", DataType::Boolean)
    )
}

#[derive(Clone, Copy)]
pub(super) enum Disclosure {
    Descriptor { include_catalog_columns: bool },
    Bundle,
}

pub(super) async fn respond(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    version: i64,
    expected_snapshot_id: Option<&str>,
    disclosure: Disclosure,
) -> UnityCatalogResult<Response> {
    if Uuid::parse_str(table_id).is_err() || version < 0 {
        return Err(bad_request("delta_read_invalid_table_id_or_version"));
    }
    if version > MAX_PINNED_DELTA_VERSION {
        return Err(limit_exceeded());
    }
    if matches!(disclosure, Disclosure::Bundle) && expected_snapshot_id.is_none() {
        return Err(bad_request("delta_read_pin_required"));
    }
    tokio::time::timeout(
        READ_TIMEOUT,
        disclose_snapshot(
            state,
            ctx,
            table_id,
            version,
            expected_snapshot_id,
            disclosure,
        ),
    )
    .await
    .map_err(|_| UnityCatalogError::ServiceUnavailable {
        message: "delta_read_deadline_exceeded".to_string(),
    })?
}

async fn disclose_snapshot(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    version: i64,
    expected_snapshot_id: Option<&str>,
    disclosure: Disclosure,
) -> UnityCatalogResult<Response> {
    let mut catalog = RequestCatalog::new(state, ctx);
    let verified = verify_snapshot(
        &mut catalog,
        table_id,
        version,
        expected_snapshot_id,
        SnapshotRead::Bundle(disclosure),
    )
    .await?;
    match disclosure {
        Disclosure::Descriptor {
            include_catalog_columns,
        } => delta_descriptor_response(
            &verified.authority.table,
            &verified.authority.columns,
            verified.snapshot.fields,
            &verified.identity,
            include_catalog_columns,
        ),
        Disclosure::Bundle => bundle_response(ctx, &verified),
    }
}

fn delta_descriptor_response(
    table: &Table,
    columns: &[Column],
    fields: Vec<SchemaField>,
    identity: &Value,
    include_catalog_columns: bool,
) -> UnityCatalogResult<Response> {
    dataset_descriptor_response(
        table,
        include_catalog_columns.then_some(columns),
        &descriptor_schema(fields, columns),
        identity,
        &json!({
            "object": "bounded_delta_snapshot_v1", "snapshot": "explicit_committed_delta_version",
            "row_filter": "unsupported", "column_mask": "unsupported",
        }),
    )
}

fn bundle_response(
    ctx: &UnityCatalogRequestContext,
    verified: &VerifiedSnapshot,
) -> UnityCatalogResult<Response> {
    json_response(&json!({
        "input_identity": verified.identity,
        "objects": verified.snapshot.objects.iter().map(SnapshotObject::wire).collect::<Vec<_>>(),
        "authorization": {
            "permission_watermark": verified.authority.authorization.observed.published.ledger_watermark,
            "audit_event_id": verified.authority.authorization.decision.audit_event_id,
            "principal_sha256": sha256_hex(ctx.user_id.as_deref().unwrap_or_default().as_bytes()),
        },
    }))
}

struct VerifiedSnapshot {
    authority: SnapshotAuthority,
    identity: Value,
    snapshot: Snapshot,
}

#[derive(Clone, Copy)]
enum SnapshotRead {
    Bundle(Disclosure),
    Retained,
    RangeBinding,
}

struct SnapshotAuthority {
    source: SnapshotSource,
    table: Table,
    columns: Vec<Column>,
    authorization: AuthorizedCredentialPath,
}

impl SnapshotAuthority {
    fn governance<'a>(
        &'a self,
        ctx: &'a UnityCatalogRequestContext,
    ) -> UnityCatalogResult<DeltaGovernance<'a>> {
        DeltaGovernance::new(&self.authorization, &ctx.workspace, &self.source.root.uri)
    }
}

struct SnapshotSource {
    catalog: ScopedStorage,
    analytical: Option<ScopedStorage>,
    root: DeltaRoot,
    fingerprint: String,
}

impl SnapshotSource {
    fn storage(&self) -> &ScopedStorage {
        self.analytical.as_ref().unwrap_or(&self.catalog)
    }

    fn matches(&self, other: &Self) -> bool {
        self.fingerprint == other.fingerprint
            && self.analytical.is_some() == other.analytical.is_some()
            && self.root.uri == other.root.uri
            && self.catalog.same_root(&other.catalog)
            && self.storage().same_root(other.storage())
    }
}

/// Authorizes and selects a finite hold for Flow's read-only task.
///
/// # Errors
///
/// Refuses unbound catalog identity, wrong pins, unauthorized reads, and
/// profiles whose analytical objects are outside the co-located retention authority.
pub async fn retain_managed_delta_input(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: Uuid,
    version: i64,
    expected_snapshot_id: &str,
    plan_id: &str,
    retention: Option<&R2ReaderHoldProfile>,
) -> UnityCatalogResult<(ManagedDeltaSnapshotRef, String)> {
    let storage = scoped_storage(state, ctx)?;
    if !state.config.table_reads_enabled || !supports_reader_holds(&storage, retention) {
        return Err(unsupported_hold());
    }
    if !(0..=MAX_PINNED_DELTA_VERSION).contains(&version)
        || !is_lowercase_sha256(expected_snapshot_id)
    {
        return Err(bad_request("delta_read_explicit_pin_required"));
    }
    let table_id = table_id.to_string();
    let mut catalog = RequestCatalog::new(state, ctx);
    let verified = tokio::time::timeout(
        READ_TIMEOUT,
        verify_snapshot(
            &mut catalog,
            &table_id,
            version,
            Some(expected_snapshot_id),
            SnapshotRead::Retained,
        ),
    )
    .await
    .map_err(|_| unsupported_hold())??;
    let catalog_id = explicit_catalog_id(&mut catalog, &verified.authority.table).await?;
    let (table, columns) = catalog.load_table(&table_id).await?;
    if table_fingerprint(&table, &columns)?
        != table_fingerprint(&verified.authority.table, &verified.authority.columns)?
    {
        return Err(table_read_conflict());
    }
    verified
        .authority
        .authorization
        .revalidate(state, ctx)
        .await?;
    retain_verified_snapshot(
        &storage,
        plan_id,
        catalog_id,
        verified.identity,
        verified
            .snapshot
            .objects
            .into_iter()
            .map(|object| object.identity)
            .collect(),
        retention,
    )
    .await
    .map_err(map_catalog_error)
}

/// Buffers the exact co-located bundle under the submitter's current UC authority.
///
/// The Flow host must independently authorize
/// the attempt and live reader hold before releasing the response.
///
/// # Errors
/// Rejects changes in scope, catalog incarnation, permissions or exact snapshot bytes.
pub async fn read_managed_delta_input(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    reference: &ManagedDeltaSnapshotRef,
    retention: Option<&R2ReaderHoldProfile>,
) -> UnityCatalogResult<Response> {
    let storage = scoped_storage(state, ctx)?;
    if !state.config.table_reads_enabled
        || !supports_reader_holds(&storage, retention)
        || !reference.matches_scope(&storage)
    {
        return Err(unsupported_hold());
    }

    let table_id = reference.table_id.to_string();
    let mut catalog = RequestCatalog::new(state, ctx);
    let verified = verify_snapshot(
        &mut catalog,
        &table_id,
        reference.delta_version,
        Some(&reference.snapshot_id),
        SnapshotRead::Retained,
    )
    .await?;
    if explicit_catalog_id(&mut catalog, &verified.authority.table).await? != reference.catalog_id {
        return Err(table_read_conflict());
    }
    let response = bundle_response(ctx, &verified)?;
    verified
        .authority
        .authorization
        .revalidate(state, ctx)
        .await?;
    Ok(response)
}

async fn explicit_catalog_id(
    catalog: &mut RequestCatalog<'_>,
    table: &Table,
) -> UnityCatalogResult<Uuid> {
    catalog
        .reader()
        .await?
        .ok_or_else(unsupported_hold)?
        .explicit_table_catalog_id(&table.id, &table.namespace_id)
        .await
        .map_err(map_catalog_error)?
        .and_then(|id| Uuid::parse_str(&id).ok())
        .ok_or_else(unsupported_hold)
}

fn unsupported_hold() -> UnityCatalogError {
    UnityCatalogError::ServiceUnavailable {
        message: "managed_delta_reader_hold_authority_unavailable".into(),
    }
}

async fn authorize_snapshot(
    catalog: &mut RequestCatalog<'_>,
    table_id: &str,
    read: SnapshotRead,
) -> UnityCatalogResult<SnapshotAuthority> {
    let (state, ctx) = (catalog.state, catalog.ctx);
    let table_auth = authorize_table_access(state, ctx, table_id, Privilege::Select).await?;
    let (table, columns) = catalog.load_table(table_id).await?;
    let storage = scoped_storage(state, ctx)?;
    let analytical =
        resolve_analytical_storage(state.managed_delta_storage.as_ref(), &storage, &table)
            .await
            .map_err(map_catalog_error)?;
    if matches!(read, SnapshotRead::Retained) && analytical.is_some() {
        return Err(unsupported_hold());
    }
    let root = DeltaRoot::resolve(state, ctx, &table, analytical.is_some())?;
    let fingerprint = table_fingerprint(&table, &columns)?;
    let authorization = authorize_path_access(
        state,
        ctx,
        &root.uri,
        CredentialOperation::Read,
        Some(table_auth.target),
        Some(table_auth.observed),
        DEFAULT_CREDENTIAL_TTL,
    )
    .await?;
    Ok(SnapshotAuthority {
        source: SnapshotSource {
            catalog: storage,
            analytical,
            root,
            fingerprint,
        },
        table,
        columns,
        authorization,
    })
}

async fn verify_snapshot(
    catalog: &mut RequestCatalog<'_>,
    table_id: &str,
    version: i64,
    expected_snapshot_id: Option<&str>,
    read: SnapshotRead,
) -> UnityCatalogResult<VerifiedSnapshot> {
    let (state, ctx) = (catalog.state, catalog.ctx);
    let initial = authorize_snapshot(catalog, table_id, read).await?;
    let snapshot = load_snapshot(
        &initial.source.catalog,
        initial.source.storage(),
        &initial.source.root.paths,
        &initial.governance(ctx)?,
        version,
        read,
    )
    .await?;
    if initial.source.analytical.is_some() && !snapshot.matches_allocated_schema() {
        return Err(bad_request("delta_read_allocated_schema_mismatch"));
    }
    let (snapshot_id, identity) =
        snapshot.identity(ctx, &initial.table.id, &initial.source.fingerprint, version)?;

    let authority = authorize_snapshot(catalog, table_id, read).await?;
    if !initial.source.matches(&authority.source) {
        return Err(table_read_conflict());
    }
    let final_governance = authority.governance(ctx)?;
    for object in &snapshot.objects {
        final_governance.check(&object.identity.path)?;
    }
    authority.authorization.revalidate(state, ctx).await?;
    if expected_snapshot_id.is_some_and(|expected| expected != snapshot_id) {
        return Err(UnityCatalogError::Conflict {
            message: "table_read_snapshot_mismatch".to_string(),
        });
    }
    if matches!(
        read,
        SnapshotRead::Bundle(Disclosure::Descriptor {
            include_catalog_columns: true
        })
    ) {
        super::validate_catalog_columns(ctx, &authority.table, &authority.columns)?;
    }
    audit::emit_table_read_allow(
        state,
        ctx,
        table_id,
        &snapshot_id,
        &authority.authorization.observed.published.ledger_watermark,
        &authority.authorization.decision,
    );

    Ok(VerifiedSnapshot {
        authority,
        identity,
        snapshot,
    })
}

pub(in crate::routes) struct DeltaRoot {
    pub(in crate::routes) paths: DeltaPaths,
    pub(in crate::routes) uri: String,
}

impl DeltaRoot {
    pub(in crate::routes) fn resolve(
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        table: &Table,
        allocated: bool,
    ) -> UnityCatalogResult<Self> {
        if TableFormat::effective(table.format.as_deref()).ok() != Some(TableFormat::Delta)
            || !table
                .table_type
                .as_deref()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("managed"))
        {
            return Err(bad_request("delta_read_managed_delta_required"));
        }
        if table.properties.as_ref().is_some_and(|properties| {
            properties.keys().any(|name| {
                !(matches!(
                    name.as_str(),
                    "arco.dataset.grain"
                        | "arco.dataset.units"
                        | "arco.dataset.loaded_at"
                        | "arco.dataset.source_data_cutoff"
                ) || allocated && name == PLACEMENT_PROPERTY)
            })
        }) {
            return Err(bad_request("delta_read_unsupported_table_properties"));
        }
        let id = Uuid::parse_str(&table.id)
            .map_err(|_| bad_request("delta_read_invalid_table_id_or_version"))?;
        let paths = DeltaPaths::legacy(id);
        if allocated {
            let uri = table.location.clone().ok_or_else(path_denied)?;
            return Ok(Self { paths, uri });
        }
        let bucket = state
            .config
            .table_read_storage_root
            .as_deref()
            .filter(|root| root.starts_with("s3://"))
            .ok_or_else(|| UnityCatalogError::ServiceUnavailable {
                message: "delta_read_storage_mapping_unavailable".to_string(),
            })?;
        let uri = format!(
            "{bucket}/tenant={}/workspace={}/{}/",
            ctx.tenant,
            ctx.workspace,
            paths.table_root()
        );
        if let Some(location) = table.location.as_deref() {
            let mapped = GovernedPath::parse(location).map(|path| path.canonical_uri());
            let writer_paths =
                DeltaPaths::from_table_location(id, Some(location), &ctx.tenant, &ctx.workspace);
            if mapped.as_deref().ok() != Some(uri.as_str())
                || writer_paths.as_ref().ok() != Some(&paths)
            {
                return Err(bad_request("delta_read_location_not_mapped"));
            }
        }
        Ok(Self { paths, uri })
    }
}

struct DeltaGovernance<'a> {
    authorization: &'a AuthorizedCredentialPath,
    workspace: &'a str,
    root: &'a str,
    authority: PathDecision,
}

impl<'a> DeltaGovernance<'a> {
    fn new(
        authorization: &'a AuthorizedCredentialPath,
        workspace: &'a str,
        root: &'a str,
    ) -> UnityCatalogResult<Self> {
        let authority = authorization
            .observed
            .published
            .state
            .authority_for_path(workspace, root)
            .map_err(|_| path_denied())?;
        if authorization.decision.authorized_object_id.as_deref() != Some(&authority.object_id)
            || authorization
                .decision
                .provider
                .as_deref()
                .is_some_and(|provider| !provider.eq_ignore_ascii_case("s3"))
        {
            return Err(path_denied());
        }
        Ok(Self {
            authorization,
            workspace,
            root,
            authority,
        })
    }

    fn check(&self, path: &str) -> UnityCatalogResult<()> {
        let uri = format!("{}{path}", self.root);
        let actual = self
            .authorization
            .observed
            .published
            .state
            .authority_for_path(self.workspace, &uri)
            .map_err(|_| path_denied())?;
        if actual == self.authority {
            Ok(())
        } else {
            Err(path_denied())
        }
    }
}

struct Snapshot {
    delta_table_id: Uuid,
    fields: Vec<SchemaField>,
    objects: Vec<SnapshotObject>,
    byte_size: u64,
}

impl Snapshot {
    fn matches_allocated_schema(&self) -> bool {
        self.fields.len() == TABLE_COLUMNS.len()
            && self
                .fields
                .iter()
                .zip(TABLE_COLUMNS)
                .all(|(field, name)| field.name == name && field.kind == "long" && !field.nullable)
    }

    fn identity(
        &self,
        ctx: &UnityCatalogRequestContext,
        table_id: &str,
        fingerprint: &str,
        version: i64,
    ) -> UnityCatalogResult<(String, Value)> {
        let manifest = self
            .objects
            .iter()
            .map(|object| &object.identity)
            .collect::<Vec<_>>();
        let Value::Object(mut identity) = json!({
            "format": "delta", "bundle_version": 1, "tenant": ctx.tenant, "workspace": ctx.workspace,
            "table_id": table_id, "table_fingerprint": fingerprint, "delta_table_id": self.delta_table_id,
            "delta_version": version, "byte_size": self.byte_size,
            "manifest_sha256": canonical_digest(&manifest)?,
        }) else {
            return Err(identity_unavailable());
        };
        let snapshot_id = canonical_digest(&identity)?;
        identity.insert("snapshot_id".to_string(), json!(snapshot_id));
        Ok((snapshot_id, Value::Object(identity)))
    }
}

async fn load_snapshot(
    catalog: &ScopedStorage,
    storage: &ScopedStorage,
    paths: &DeltaPaths,
    governance: &DeltaGovernance<'_>,
    version: i64,
    read: SnapshotRead,
) -> UnityCatalogResult<Snapshot> {
    let digests = DeltaCommitCoordinator::with_paths(catalog.clone(), paths.clone())
        .pinned_log_digests(version)
        .await
        .map_err(coordinator_error)?;
    let mut log = AppendLog::default();
    let mut objects = Vec::new();
    let mut remaining = MAX_TABLE_READ_BYTES;
    for (index, digest) in (0..=version).zip(digests) {
        let path = paths
            .delta_log_json(index)
            .map_err(|error| table_read_storage_error(&error))?;
        let relative = path
            .strip_prefix(paths.table_root())
            .and_then(|suffix| suffix.strip_prefix('/'))
            .ok_or_else(path_denied)?;
        let object = read_object(
            storage,
            paths,
            governance,
            relative,
            &digest,
            remaining.min(MAX_LOG_BYTES),
            read,
        )
        .await?;
        log.admit(&object.bytes, index == 0)?;
        remaining -= object.identity.byte_size;
        objects.push(object);
    }
    let metadata = log.metadata.ok_or_else(unsupported_log)?;
    for (path, file) in log.files {
        let object = read_object(
            storage,
            paths,
            governance,
            &path,
            &file.sha256,
            remaining,
            read,
        )
        .await?;
        if object.identity.byte_size != file.size {
            return Err(changed_object());
        }
        preflight_parquet_footer(&object.bytes)?;
        remaining -= object.identity.byte_size;
        objects.push(object);
    }
    Ok(Snapshot {
        delta_table_id: metadata.id,
        fields: metadata.fields,
        objects,
        byte_size: MAX_TABLE_READ_BYTES - remaining,
    })
}

struct SnapshotObject {
    identity: ManagedDeltaSnapshotObject,
    bytes: Bytes,
    provider_identity: Option<ObjectMeta>,
}

impl SnapshotObject {
    fn wire(&self) -> Value {
        json!({
            "path": self.identity.path, "byte_size": self.identity.byte_size,
            "sha256": self.identity.sha256,
            "data_base64": base64::engine::general_purpose::STANDARD.encode(&self.bytes),
        })
    }
}

async fn read_object(
    storage: &ScopedStorage,
    paths: &DeltaPaths,
    governance: &DeltaGovernance<'_>,
    relative: &str,
    expected_sha256: &str,
    limit: u64,
    read: SnapshotRead,
) -> UnityCatalogResult<SnapshotObject> {
    governance.check(relative)?;
    let path = format!("{}/{relative}", paths.table_root());
    let (bytes, byte_size, provider_identity) = if matches!(read, SnapshotRead::RangeBinding) {
        let limit = usize::try_from(limit).map_err(|_| limit_exceeded())?;
        let (bytes, meta) = storage
            .get_bounded_for_conditional_range(&path, limit)
            .await
            .map_err(|error| table_read_storage_error(&error))?;
        (bytes, meta.size, Some(meta))
    } else {
        let meta = storage
            .head_raw(&path)
            .await
            .map_err(|error| table_read_storage_error(&error))?
            .ok_or_else(|| UnityCatalogError::NotFound {
                message: "delta_read_object_not_found".to_string(),
            })?;
        if meta.size > limit {
            return Err(limit_exceeded());
        }
        if meta.size == 0 {
            return Err(changed_object());
        }
        let bytes = storage
            .get_range(&path, 0..meta.size)
            .await
            .map_err(|error| table_read_storage_error(&error))?;
        (bytes, meta.size, None)
    };
    if byte_size > limit {
        return Err(limit_exceeded());
    }
    if byte_size == 0
        || u64::try_from(bytes.len()).ok() != Some(byte_size)
        || sha256_hex(&bytes) != expected_sha256
    {
        return Err(changed_object());
    }
    Ok(SnapshotObject {
        identity: ManagedDeltaSnapshotObject {
            path: relative.to_string(),
            byte_size,
            sha256: expected_sha256.to_string(),
        },
        bytes,
        provider_identity,
    })
}

// Admit a subset with no removals or schema changes, so every admitted add is
// in the snapshot. The native reader still resolves and reads the Delta log.
#[derive(Default)]
struct AppendLog {
    initial_protocol: bool,
    metadata: Option<SnapshotMetadata>,
    files: BTreeMap<String, DataFile>,
}

struct SnapshotMetadata {
    id: Uuid,
    fields: Vec<SchemaField>,
}

struct DataFile {
    size: u64,
    sha256: String,
}

impl AppendLog {
    fn admit(&mut self, bytes: &[u8], initial: bool) -> UnityCatalogResult<()> {
        let log = std::str::from_utf8(bytes).map_err(|_| unsupported_log())?;
        for line in log.lines() {
            let action: Action = serde_json::from_str(line).map_err(|_| unsupported_log())?;
            match action {
                Action::Protocol(protocol)
                    if initial
                        && !self.initial_protocol
                        && (protocol.min_reader_version, protocol.min_writer_version) == (1, 2) =>
                {
                    self.initial_protocol = true;
                }
                Action::Metadata(metadata) if initial && self.metadata.is_none() => {
                    self.metadata = Some(metadata.admit()?);
                }
                Action::Add(add) => self.admit_add(add)?,
                Action::CommitInfo => {}
                Action::Protocol(_) | Action::Metadata(_) => return Err(unsupported_log()),
            }
        }
        if !self.initial_protocol || self.metadata.is_none() {
            return Err(unsupported_log());
        }
        Ok(())
    }

    fn admit_add(&mut self, add: Add) -> UnityCatalogResult<()> {
        if !valid_file_name(&add.path) {
            return Err(bad_request("delta_read_out_of_scope_object"));
        }
        if !add.partition_values.is_empty() || !add.data_change || add.size == 0 {
            return Err(unsupported_log());
        }
        if self.files.len() >= MAX_DATA_FILES {
            return Err(limit_exceeded());
        }
        let sha256 = add
            .tags
            .get(CONTENT_SHA256_TAG)
            .filter(|hash| is_lowercase_sha256(hash))
            .ok_or_else(|| UnityCatalogError::Conflict {
                message: "delta_read_data_identity_unavailable".to_string(),
            })?;
        if self
            .files
            .keys()
            .any(|path| path.eq_ignore_ascii_case(&add.path))
        {
            return Err(unsupported_log());
        }
        self.files.insert(
            add.path,
            DataFile {
                size: add.size,
                sha256: sha256.clone(),
            },
        );
        Ok(())
    }
}

#[derive(Deserialize)]
enum Action {
    #[serde(rename = "protocol")]
    Protocol(Protocol),
    #[serde(rename = "metaData")]
    Metadata(Metadata),
    #[serde(rename = "add")]
    Add(Add),
    #[serde(rename = "commitInfo", deserialize_with = "commit_info")]
    CommitInfo,
}

fn commit_info<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    Map::<String, Value>::deserialize(deserializer).map(|_| ())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Protocol {
    min_reader_version: u8,
    min_writer_version: u8,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Metadata {
    id: Uuid,
    format: Format,
    schema_string: String,
    partition_columns: Vec<String>,
    configuration: Map<String, Value>,
    #[serde(rename = "name")]
    _name: Option<String>,
    #[serde(rename = "description")]
    _description: Option<String>,
    #[serde(rename = "createdTime")]
    _created_time: Option<i64>,
}

impl Metadata {
    fn admit(self) -> UnityCatalogResult<SnapshotMetadata> {
        if !self.partition_columns.is_empty()
            || !self.configuration.is_empty()
            || self.format.provider != "parquet"
            || !self.format.options.is_empty()
        {
            return Err(unsupported_log());
        }
        let schema: LogSchema =
            serde_json::from_str(&self.schema_string).map_err(|_| unsupported_log())?;
        let mut names = BTreeSet::new();
        if schema.kind != "struct"
            || schema.fields.is_empty()
            || schema.fields.len() > MAX_COLUMNS
            || schema.fields.iter().any(|field| {
                field.name.is_empty()
                    || field.name.len() > 128
                    || !field.metadata.is_empty()
                    || !names.insert(field.name.to_ascii_lowercase())
                    || !matches!(
                        field.kind.as_str(),
                        "date" | "long" | "integer" | "string" | "boolean"
                    )
            })
        {
            return Err(unsupported_log());
        }
        Ok(SnapshotMetadata {
            id: self.id,
            fields: schema.fields,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Format {
    provider: String,
    options: Map<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Add {
    path: String,
    size: u64,
    data_change: bool,
    partition_values: Map<String, Value>,
    #[serde(rename = "modificationTime")]
    _modification_time: i64,
    #[serde(default)]
    tags: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogSchema {
    #[serde(rename = "type")]
    kind: String,
    fields: Vec<SchemaField>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaField {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    nullable: bool,
    metadata: Map<String, Value>,
}

fn valid_file_name(path: &str) -> bool {
    path.strip_suffix(".parquet").is_some_and(|stem| {
        stem.len() <= MAX_DATA_NAME_STEM_BYTES
            && stem
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && stem
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    })
}

fn descriptor_schema(fields: Vec<SchemaField>, columns: &[Column]) -> Vec<Value> {
    fields
        .into_iter()
        .map(|field| {
            let meaning = columns
                .iter()
                .find(|column| column.name == field.name)
                .and_then(|column| column.description.as_deref());
            json!({"name":field.name,"type":field.kind,"nullable":field.nullable,"meaning":meaning})
        })
        .collect()
}

fn canonical_digest(value: &impl Serialize) -> UnityCatalogResult<String> {
    to_canonical_bytes(value)
        .map(|bytes| sha256_hex(&bytes))
        .map_err(|_| identity_unavailable())
}

fn identity_unavailable() -> UnityCatalogError {
    UnityCatalogError::Internal {
        message: "delta_read_identity_unavailable".to_string(),
    }
}

fn coordinator_error(error: DeltaError) -> UnityCatalogError {
    match error {
        DeltaError::NotFound { message } => UnityCatalogError::NotFound { message },
        DeltaError::Conflict { message } => UnityCatalogError::Conflict { message },
        _ => {
            tracing::warn!(internal_error = %error, "redacted Delta read coordinator error");
            UnityCatalogError::ServiceUnavailable {
                message: "delta_read_coordinator_unavailable".to_string(),
            }
        }
    }
}

fn bad_request(message: &str) -> UnityCatalogError {
    UnityCatalogError::BadRequest {
        message: message.to_string(),
    }
}

fn unsupported_log() -> UnityCatalogError {
    bad_request("delta_read_unsupported_log")
}

fn path_denied() -> UnityCatalogError {
    UnityCatalogError::Forbidden {
        message: "delta_read_storage_authority_denied".to_string(),
    }
}

fn limit_exceeded() -> UnityCatalogError {
    UnityCatalogError::PayloadTooLarge {
        message: "delta_read_limit_exceeded".to_string(),
    }
}

fn changed_object() -> UnityCatalogError {
    UnityCatalogError::Conflict {
        message: "delta_read_object_identity_mismatch".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::TimeUnit;

    use super::{
        Column, DataType, SchemaField, Table, Value, canonical_digest, compatible_parquet_type,
        delta_descriptor_response, json, table_fingerprint, to_canonical_bytes,
    };
    use axum::body::to_bytes;

    fn descriptor_fixture() -> (Table, [Column; 2]) {
        let table = Table {
            id: "01900000-0000-7000-8000-000000000001".into(),
            namespace_id: "analytics".into(),
            name: "orders".into(),
            description: Some("Orders".into()),
            location: None,
            format: Some("delta".into()),
            table_type: Some("MANAGED".into()),
            properties: None,
            created_at: 1,
            updated_at: 1,
            owner_principal_id: None,
        };
        let column = |id: &str, name: &str, kind: &str, ordinal| Column {
            id: id.into(),
            table_id: table.id.clone(),
            name: name.into(),
            data_type: kind.into(),
            is_nullable: false,
            ordinal,
            description: None,
        };
        let columns = [
            column(
                "01900000-0000-7000-8000-000000000003",
                "amount_cents",
                "long",
                1,
            ),
            column(
                "01900000-0000-7000-8000-000000000002",
                "order_id",
                "string",
                0,
            ),
        ];
        (table, columns)
    }

    #[test]
    fn equal_ordinals_sort_by_id() {
        let (_, mut columns) = descriptor_fixture();
        columns[0].ordinal = columns[1].ordinal;
        assert!(columns[0].id > columns[1].id);
        let ordered = super::super::ordered_columns(&columns);
        assert_eq!(ordered.first().unwrap().id, columns[1].id);
        assert_eq!(ordered.last().unwrap().id, columns[0].id);
    }

    #[tokio::test]
    async fn catalog_columns_fixture_keeps_delta_fields_separate() {
        let (table, columns) = descriptor_fixture();
        let mut identity = json!({
            "format":"delta","bundle_version":1,"tenant":"acme","workspace":"sales",
            "table_id":table.id, "table_fingerprint":table_fingerprint(&table,&columns).unwrap(),
            "delta_table_id":"11111111-2222-4333-8444-555555555555","delta_version":0,
            "byte_size":1024,"manifest_sha256":"a".repeat(64)
        });
        let digest = canonical_digest(&identity).unwrap();
        identity
            .as_object_mut()
            .unwrap()
            .insert("snapshot_id".into(), json!(digest));
        let fields = |name: &str| -> Vec<SchemaField> {
            serde_json::from_value(json!([
                {"name":"order_id","type":"string","nullable":false,"metadata":{}},
                {"name":name,"type":"long","nullable":false,"metadata":{}}
            ]))
            .unwrap()
        };
        let describe = |name, include| {
            delta_descriptor_response(&table, &columns, fields(name), &identity, include).unwrap()
        };
        let decode = async |response: axum::response::Response| -> Value {
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
        };
        let legacy = to_bytes(describe("amount_cents", false).into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(
            legacy.as_ref(),
            include_bytes!("../../../tests/fixtures/descriptor-delta.json")
        );
        let mut extended = decode(describe("amount_cents", true)).await;
        let expected = include_str!("../../../tests/fixtures/catalog-columns-v1.json").trim_end();
        assert_eq!(
            to_canonical_bytes(&extended).unwrap().as_slice(),
            expected.as_bytes()
        );
        let different = decode(describe("gross", true)).await;
        assert_eq!(different["catalog_columns"], extended["catalog_columns"]);
        assert_eq!(different["schema"][1]["name"], "gross");
        assert!(different["schema"][1].get("column_id").is_none());
        extended.as_object_mut().unwrap().remove("catalog_columns");
        assert_eq!(decode(describe("amount_cents", false)).await, extended);

        let mut stale = identity.clone();
        stale
            .as_object_mut()
            .unwrap()
            .insert("table_fingerprint".into(), json!("0".repeat(64)));
        assert!(
            delta_descriptor_response(&table, &columns, fields("amount_cents"), &stale, true)
                .is_err()
        );
    }

    #[tokio::test]
    async fn parquet_descriptor_matches_base_bytes() {
        use super::super::{AuthorizedTableRead, snapshot_id, table_descriptor_response};

        let (mut table, columns) = descriptor_fixture();
        let ctx = super::super::tests::context("acme");
        table.format = Some("parquet".into());
        let table_fingerprint = table_fingerprint(&table, &columns).unwrap();
        let object_version_sha256 = "a".repeat(64);
        let content_sha256 = "b".repeat(64);
        let physical_schema_sha256 = "c".repeat(64);
        let snapshot_id = snapshot_id(
            &ctx,
            &table.id,
            &table_fingerprint,
            &object_version_sha256,
            &content_sha256,
            1024,
            &physical_schema_sha256,
        )
        .unwrap();
        let read = AuthorizedTableRead {
            bytes: bytes::Bytes::new(),
            table,
            columns: columns.into(),
            table_fingerprint,
            object_version_sha256,
            content_sha256,
            byte_size: 1024,
            physical_schema_sha256,
            snapshot_id,
            permission_watermark: String::new(),
            audit_event_id: String::new(),
        };
        let response = table_descriptor_response(&ctx, &read, false).unwrap();
        let legacy = to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(
            legacy.as_ref(),
            include_bytes!("../../../tests/fixtures/descriptor-parquet.json")
        );
    }

    #[test]
    fn delta_long_accepts_arrow_duration_but_not_timestamp() {
        use TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};

        for unit in [Second, Millisecond, Microsecond, Nanosecond] {
            assert!(
                compatible_parquet_type("long", &DataType::Duration(unit)),
                "Delta long must accept an Arrow duration in {unit:?}"
            );
        }
        assert!(!compatible_parquet_type(
            "long",
            &DataType::Timestamp(Microsecond, Some("UTC".into()))
        ));
    }
}
