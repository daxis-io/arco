//! Schema create on one indexed metastore, with the catalog's shared interpreter.
use std::future::Future;
use std::sync::OnceLock;

use arco_core::ControlPlaneScope;
use arco_indexed_state::{Allocation, Authority, PointTxn, Token, Work};
use serde::Serialize;
use serde_json::value::RawValue;

use super::indexed_commit::{Command, Create, Publisher};
use super::indexed_records::{
    Answer, Request, SchemaBody, engine_error, from_stored, stage_guard, to_stored,
};
use super::{
    Bytes, CATALOG_KIND, CatalogError, FormatCapabilityMarkerV1, Result, SCHEMA_KIND,
    SchemaPointTxn, ScopedStorage, Uuid, WriteOptions, name_index_key, require_index,
    response_schema, stage_schema, validate_name,
};
use crate::authz::enforce::CatalogAuthorizer;
use crate::metastore::ledger::MetastoreLedgerWatermark;
use crate::metastore::ledger::permission_checkpoint::PermissionPin;
use crate::state_store::VersionedValue;
use crate::storage_allocation::IndexedReads;
use crate::write_options::IdempotencyKey;

#[cfg(all(test, feature = "test-utils"))]
use super::{
    Instant, Utc,
    indexed_records::{Allow, Source, current_owner},
};
#[cfg(all(test, feature = "test-utils"))]
use crate::authz::enforce::CatalogCaller;
#[cfg(all(test, feature = "test-utils"))]
use arco_indexed_state::Error;

/// Schema command bound to one explicitly allocated indexed metastore.
pub struct IndexedSchemaWriter {
    storage: ScopedStorage,
    authority: Authority,
    immutable_reads: Option<IndexedReads>,
    active_marker: OnceLock<Box<FormatCapabilityMarkerV1>>,
}

/// Result of a selected indexed schema mutation or a verified retry.
pub struct IndexedSchemaCommit {
    /// Stored schema JSON, or committed status alone when the created ID is hidden.
    pub response: Box<RawValue>,
    /// Exact indexed revision for experimental readback.
    pub revision: Token,
    /// Engine work across attempted publications and fresh reconciliation.
    pub work: Work,
}

fn key(bytes: &[u8]) -> String {
    format!("kv/{}", hex::encode(bytes))
}

/// Catalog-tree rows. Names have their own encoding here, so that the shared
/// interpreter and `control/v1` stay as they are.
impl SchemaPointTxn for PointTxn {
    async fn point_get(&mut self, bytes: &[u8]) -> Result<Option<VersionedValue>> {
        self.get(&key(bytes))
            .await
            .map_err(engine_error)?
            .map(|(value, generation)| {
                Ok(VersionedValue::new(from_stored(bytes, value)?, generation))
            })
            .transpose()
    }

    async fn point_put(&mut self, bytes: &[u8], value: Bytes) -> Result<()> {
        self.put(&key(bytes), to_stored(bytes, value)?.to_vec())
            .await
            .map_err(engine_error)
    }

    async fn point_assert_absent(&mut self, bytes: &[u8]) -> Result<()> {
        self.assert_absent(&key(bytes)).await.map_err(engine_error)
    }
}

/// The input of a create. The request digest covers every field but the ID,
/// which the server draws once for all attempts.
#[derive(Serialize)]
pub(super) struct NewSchema<'a> {
    #[serde(skip)]
    pub(super) id: String,
    pub(super) catalog: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) description: Option<&'a str>,
    pub(super) name: &'a str,
}

impl IndexedSchemaWriter {
    /// Use the same checked identity as the catalog server for this allocation.
    /// The caller supplies the verified claim value, as in indexed HTTP.
    ///
    /// # Errors
    /// Refuses an unrelated or unbound catalog and an unchecked writer.
    pub fn with_tenant_identity(mut self, catalog: &super::IndexedCatalog) -> Result<Self> {
        let reads = self.immutable_reads.as_mut().ok_or_else(refused)?;
        if !reads.same_allocation(&catalog.immutable_reads) {
            return Err(refused());
        }
        reads.tenant = Some(catalog.immutable_reads.tenant.clone().ok_or_else(refused)?);
        Ok(self)
    }

    pub(crate) fn new(
        storage: ScopedStorage,
        immutable_reads: Option<IndexedReads>,
        allocation: Allocation,
    ) -> Self {
        Self {
            authority: Authority::new(storage.clone(), allocation),
            immutable_reads,
            storage,
            active_marker: OnceLock::new(),
        }
    }

    /// Creates a schema, or returns the original result of the same request.
    ///
    /// The trusted embedder must load the enforcing authorizer for exactly the
    /// given metastore and ledger position, which is the one that the pinned HEAD
    /// names. The command loads it for every attempt before replay or mutation,
    /// also after a stale CAS or an unknown write outcome. The schema and its records publish together.
    ///
    /// The idempotency key, if there is one, is the caller's canonical `UUIDv7`.
    /// Without a key there is no receipt, and a second request is a second create.
    ///
    /// # Errors
    /// Refuses missing admission, inactive caller binding, unsupported write options,
    /// incompatible state, and writes whose outcome cannot be reconciled.
    pub async fn create_schema<Load, LoadFuture>(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
        load: Load,
    ) -> Result<IndexedSchemaCommit>
    where
        Load: Fn(ControlPlaneScope, MetastoreLedgerWatermark) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        self.create_schema_pinned(catalog, name, description, opts, |scope, pin| {
            load(scope, pin.into_position())
        })
        .await
    }

    /// Like [`Self::create_schema`], with the immutable proof from the same pinned HEAD.
    ///
    /// # Errors
    /// The same errors as [`Self::create_schema`], including an uncovered permission prefix.
    pub async fn create_schema_pinned<Load, LoadFuture>(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        opts: WriteOptions,
        load: Load,
    ) -> Result<IndexedSchemaCommit>
    where
        Load: Fn(ControlPlaneScope, PermissionPin) -> LoadFuture + Send + Sync,
        LoadFuture: Future<Output = Result<CatalogAuthorizer>> + Send,
    {
        validate_name(name, "schema")?;
        check_options(&opts)?;
        let caller = opts.caller.as_ref().ok_or_else(refused)?;
        let command = NewSchema {
            id: Uuid::now_v7().to_string(),
            catalog,
            description,
            name,
        };
        let key = opts.idempotency_key.as_ref().map(IdempotencyKey::as_str);
        let command = Command::for_caller(
            &self.authority,
            self.immutable_reads.as_ref(),
            caller.clone(),
            Create::Schema(command),
            key,
        )?;
        let (saved, work) = Publisher::new(
            &self.authority,
            &self.storage,
            self.immutable_reads.as_ref(),
            &self.active_marker,
            false,
        )
        .single(command, &load)
        .await?;
        Ok(IndexedSchemaCommit {
            response: saved.response,
            revision: saved.revision,
            work,
        })
    }
}

/// The ID that a catalog name has in the pinned revision.
pub(super) async fn find_catalog(txn: &mut PointTxn, name: &str) -> Result<Option<String>> {
    let key = name_index_key(CATALOG_KIND, None, name);
    match require_index(txn, &key, "catalog", name).await {
        Ok(id) => Ok(Some(id)),
        Err(CatalogError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn refused() -> CatalogError {
    CatalogError::RequestFailed {
        http_status: 403,
        message: "catalog schema creation is forbidden".into(),
    }
}

fn check_options(opts: &WriteOptions) -> Result<()> {
    if opts.if_match.is_some()
        || opts.decision_audit.is_some()
        || opts.decision_sink.is_some()
        || opts.transaction_identity.is_some()
        || opts.validated_transaction_request_hash.is_some()
    {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: "indexed schema create requires its own fresh decision and a direct write"
                .into(),
        });
    }
    Ok(())
}

/// Stage the schema, its name and guard. The common runner adds the records.
pub(super) async fn stage_create(
    txn: &mut PointTxn,
    request: &Request,
    command: &NewSchema<'_>,
    catalog_id: &str,
) -> Result<Answer> {
    let created = stage_schema(
        txn,
        &command.id,
        catalog_id.into(),
        command.name,
        command.description.map(str::to_string),
        None,
        None,
        request.occurred_at_ms,
        Some(&request.principal),
    )
    .await?;
    stage_guard(txn, SCHEMA_KIND, &command.id, &request.principal).await?;
    Answer::schema(&SchemaBody::new(
        command.catalog,
        response_schema(created)?,
    )?)
}

#[cfg(all(test, feature = "test-utils"))]
pub(super) mod tests;
