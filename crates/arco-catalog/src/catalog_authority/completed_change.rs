//! Retries of finished catalog, schema and create requests (ADR-045 section 7).
//!
//! A retry names objects as its first attempt found them. Since then the object
//! may have been renamed or dropped, and another one may have its name. So a
//! retry is not authorized on what its names lead to now, but on the objects that
//! the receipt of the first attempt recorded.

use super::{
    Catalog, CatalogAuthority, CatalogError, CatalogPatch, ControlCatalogAuthority, FrozenCommand,
    FrozenMutation, MutationResponseV1, ObjectPath, RegisterTableInSchemaRequest, Result, Schema,
    SchemaPatch, StoredReceipt, Table, WriteIdentity, WriteOptions, freeze_mutation,
    idempotency_conflict, response_catalog, response_schema, response_table,
};
use crate::state_store::ArcoStateReader;
use std::collections::BTreeMap;

/// Looks up what a caller already finished with the key of a request. Nothing is
/// written.
///
/// Each method takes the arguments of the change that it looks up. It returns
/// `None` unless a receipt records exactly this request, by this principal. That
/// includes receipts from before the scope's format-capability marker, which do
/// not name their principal. The caller of these methods then treats the request
/// like one with an unused key, so nobody else learns that a receipt exists.
///
/// A result admits the request. It does not decide what the response may show.
#[derive(Clone)]
pub struct CompletedChanges(Box<ControlCatalogAuthority>);

impl CatalogAuthority {
    /// The finished changes of this authority, or `None` for the legacy one, which
    /// keeps no such receipts.
    #[must_use]
    pub fn into_completed_changes(self) -> Option<CompletedChanges> {
        match self {
            Self::Legacy { .. } => None,
            Self::ControlV1(authority) => Some(CompletedChanges(authority)),
        }
    }
}

impl CompletedChanges {
    async fn response(
        &self,
        family: &'static str,
        command: &FrozenCommand,
        opts: WriteOptions,
    ) -> Result<Option<MutationResponseV1>> {
        let authority = &self.0;
        if opts.idempotency_key.is_none() || authority.projection_notifier_v2.is_some() {
            return Ok(None);
        }
        let frozen = freeze_mutation(family, command, opts)?;
        let gate = authority.write_format_gate().await?;
        let identity =
            WriteIdentity::resolve_with(&authority.authority_scope, frozen.caller.as_ref(), || {
                std::future::ready(Ok(gate))
            })
            .await?;
        let binding = identity.request_binding(frozen.family, &frozen.digest)?;
        let Some(bytes) = authority.store.get(&frozen.receipt_key).await? else {
            return Ok(None);
        };
        let receipt = StoredReceipt::decode(&bytes)?;
        if matches!(receipt, StoredReceipt::Unbound(_)) {
            return Ok(None);
        }
        match receipt.replay(frozen.family, &frozen.digest, binding.as_ref()) {
            Ok(response) => Ok(Some(response)),
            Err(CatalogError::PreconditionFailed { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The catalog as the finished create recorded it.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn create_catalog_with_metadata(
        &self,
        name: &str,
        description: Option<&str>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Option<Catalog>> {
        let command = FrozenCommand::CreateCatalog {
            id: String::new(),
            name: name.to_string(),
            description: description.map(str::to_string),
            properties,
            storage_root: storage_root.map(str::to_string),
        };
        let response = self.response("create_catalog", &command, opts).await?;
        response.map(response_catalog).transpose()
    }

    /// The catalog as the finished update or rename recorded it.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn patch_catalog(
        &self,
        name: &str,
        patch: CatalogPatch,
        opts: WriteOptions,
    ) -> Result<Option<Catalog>> {
        let command = FrozenCommand::PatchCatalog {
            name: name.to_string(),
            patch,
        };
        let response = self.response("patch_catalog", &command, opts).await?;
        response.map(response_catalog).transpose()
    }

    /// The path of the catalog that the finished drop removed. `None` also when
    /// the receipt is from before receipts recorded it.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn dropped_catalog(
        &self,
        name: &str,
        force: bool,
        opts: WriteOptions,
    ) -> Result<Option<ObjectPath>> {
        let command = FrozenCommand::DeleteCatalog {
            name: name.to_string(),
            force,
        };
        Ok(
            match self.response("delete_catalog", &command, opts).await? {
                Some(MutationResponseV1::CatalogDropped(id)) => {
                    Some(ObjectPath::catalog(name, Some(id)))
                }
                _ => None,
            },
        )
    }

    /// The schema as the finished create recorded it.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn create_schema_with_metadata(
        &self,
        catalog: &str,
        name: &str,
        description: Option<&str>,
        properties: Option<BTreeMap<String, String>>,
        storage_root: Option<&str>,
        opts: WriteOptions,
    ) -> Result<Option<Schema>> {
        let command = FrozenCommand::CreateSchema {
            id: String::new(),
            catalog: catalog.to_string(),
            name: name.to_string(),
            description: description.map(str::to_string),
            properties,
            storage_root: storage_root.map(str::to_string),
        };
        let response = self.response("create_schema", &command, opts).await?;
        response.map(response_schema).transpose()
    }

    /// The schema as the finished update or rename recorded it.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn patch_schema(
        &self,
        catalog: &str,
        schema: &str,
        patch: SchemaPatch,
        opts: WriteOptions,
    ) -> Result<Option<Schema>> {
        let command = FrozenCommand::PatchSchema {
            catalog: catalog.to_string(),
            name: schema.to_string(),
            patch,
        };
        let response = self.response("patch_schema", &command, opts).await?;
        response.map(response_schema).transpose()
    }

    /// The path of the schema that the finished drop removed. `None` also when
    /// the receipt is from before receipts recorded it.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn dropped_schema(
        &self,
        catalog: &str,
        schema: &str,
        force: bool,
        opts: WriteOptions,
    ) -> Result<Option<ObjectPath>> {
        let command = FrozenCommand::DeleteSchema {
            catalog: catalog.to_string(),
            name: schema.to_string(),
            force,
        };
        Ok(
            match self.response("delete_schema", &command, opts).await? {
                Some(MutationResponseV1::SchemaDropped { catalog_id, id }) => Some(
                    ObjectPath::catalog(catalog, Some(catalog_id)).with_schema(schema, Some(id)),
                ),
                _ => None,
            },
        )
    }

    /// The table as the finished registration recorded it, and the path that leads
    /// to it now. The path is `None` when the table was dropped since.
    ///
    /// # Errors
    ///
    /// Returns authority read and integrity errors.
    pub async fn register_table(
        &self,
        catalog: &str,
        schema: &str,
        request: RegisterTableInSchemaRequest,
        opts: WriteOptions,
    ) -> Result<Option<(Table, Option<ObjectPath>)>> {
        let command = FrozenCommand::RegisterTable {
            id: String::new(),
            column_ids: Vec::new(),
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            request,
        };
        let Some(response) = self.response("register_table", &command, opts).await? else {
            return Ok(None);
        };
        let table = response_table(response)?;
        let authority = CatalogAuthority::ControlV1(self.0.clone());
        let path = authority.table_path(&table.id).await?;
        Ok(Some((table, path)))
    }
}

/// Refuses a receipt that does not name its principal to a named caller, unless the
/// caller is a metastore administrator (ADR-045 section 7.5). Nobody else can show
/// that the receipt is theirs.
pub(super) fn require_receipt_access(
    frozen: &FrozenMutation,
    receipt: &StoredReceipt,
) -> Result<()> {
    let refused = matches!(receipt, StoredReceipt::Unbound(_))
        && frozen.caller.is_some()
        && !frozen.unattributed_receipts;
    if refused {
        return Err(idempotency_conflict());
    }
    Ok(())
}

/// Refuses to answer a request with a receipt for another object than the one the
/// request was authorized on, or with one that does not tell which object it is for.
/// The names of a request can lead to a replacement by now.
///
/// A path that did not resolve, and the access to receipts without a principal,
/// belong to a metastore administrator, whose right covers every object.
pub(super) fn require_recorded_path(
    frozen: &FrozenMutation,
    response: &MutationResponseV1,
) -> Result<()> {
    use FrozenCommand as Command;
    use MutationResponseV1 as Response;
    let Some(path) = &frozen.expected_path else {
        return Ok(());
    };
    let authorized = match &frozen.command {
        Command::CreateCatalog { .. } => return Ok(()),
        Command::PatchCatalog { .. }
        | Command::DeleteCatalog { .. }
        | Command::CreateSchema { .. } => path.catalog_id(),
        _ => path.schema_id(),
    };
    let recorded = match (&frozen.command, response) {
        (Command::CreateSchema { .. }, Response::Schema(record)) => Some(&record.catalog_id),
        (_, Response::Catalog(record)) => Some(&record.id),
        (_, Response::Schema(record)) => Some(&record.id),
        (_, Response::Table(record)) => Some(&record.schema_id),
        (_, Response::TableDroppedFrom { schema_id, .. }) => Some(schema_id),
        (_, Response::CatalogDropped(id) | Response::SchemaDropped { id, .. }) => Some(id),
        (_, Response::TableDropped(_) | Response::Deleted) => None,
    };
    match (authorized, recorded) {
        (None, _) => Ok(()),
        (Some(_), None) if frozen.unattributed_receipts => Ok(()),
        (Some(id), Some(recorded)) if id == recorded => Ok(()),
        _ => Err(idempotency_conflict()),
    }
}
