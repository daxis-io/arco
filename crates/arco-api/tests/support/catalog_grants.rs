//! Ledger grants and catalog objects for transaction-service fixtures.
//!
//! Permissions are seeded as events on the workspace's own permission ledger,
//! so the service under test compiles them the way it does in production.

#![allow(dead_code, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result};
use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::metastore::events::{
    CatalogObjectRecord, GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
    PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::{
    CatalogReader, CatalogWriter, RegisterTableInSchemaRequest, Tier1Compactor, WriteOptions,
};
use arco_core::storage::StorageBackend;
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_uc::permissions::{CompiledPermissionSource, MetastorePermissionSource};
use bytes::Bytes;

/// Owns every seeded securable, so no other principal gets access by ownership.
const OWNER: &str = "fixture-owner";

async fn append(
    storage: &ScopedStorage,
    event_id: &str,
    mutation: MetastoreMutation,
) -> Result<()> {
    let scope = ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let sequence = ledger
        .latest_watermark()
        .await?
        .map_or(1, |watermark| watermark.sequence + 1);
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope, event_id, sequence, mutation,
        ))
        .await?;
    Ok(())
}

/// Registers a principal that holds no grants.
pub async fn seed_principal(storage: &ScopedStorage, principal: &str) -> Result<()> {
    append(
        storage,
        &format!("principal_{principal}"),
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal.to_string(),
            name: principal.to_string(),
            principal_kind: PrincipalKind::User,
            owner: principal.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
    )
    .await
}

/// Registers a securable. [`seed_owner`] must have run.
pub async fn seed_securable(
    storage: &ScopedStorage,
    object_type: &str,
    object_id: &str,
) -> Result<()> {
    append(
        storage,
        &format!("securable_{object_type}_{object_id}"),
        MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            qualified_name: object_id.to_string(),
            owner: OWNER.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }),
    )
    .await
}

/// Registers the principal that owns seeded securables.
pub async fn seed_owner(storage: &ScopedStorage) -> Result<()> {
    seed_principal(storage, OWNER).await
}

async fn upsert_grant(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    (object_type, object_id): (&str, &str),
    lifecycle_state: LifecycleState,
    event: &str,
) -> Result<()> {
    let grant_id = format!("grant_{principal}_{object_type}_{object_id}_{privilege}");
    append(
        storage,
        &format!("{event}_{grant_id}"),
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id,
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            principal_id: principal.to_string(),
            privilege: privilege.to_string(),
            owner: "fixture".to_string(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            identity_cut: None,
        }),
    )
    .await
}

/// Grants `privilege` on one `(object type, object ID)`.
pub async fn grant(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
) -> Result<()> {
    upsert_grant(
        storage,
        principal,
        privilege,
        object,
        LifecycleState::Active,
        "add",
    )
    .await
}

/// Makes a grant that may have been revoked before. `event` tells it apart from
/// the earlier events on the same grant.
pub async fn grant_again(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
    event: &str,
) -> Result<()> {
    upsert_grant(
        storage,
        principal,
        privilege,
        object,
        LifecycleState::Active,
        event,
    )
    .await
}

/// The ID of an object that a fixture gives as `(type, name)`. A catalog or
/// schema is looked up, and a table or metastore is given by its ID.
async fn named<'a>(
    storage: &ScopedStorage,
    (object_type, object): (&'a str, &str),
) -> Result<(&'a str, String)> {
    let id = match object_type {
        "CATALOG" | "SCHEMA" => object_id(storage, object).await?,
        _ => object.to_string(),
    };
    Ok((object_type, id))
}

/// [`seed_securable`] for a catalog, `"catalog"`, or schema, `"catalog.schema"`,
/// given by name.
pub async fn seed_named_securable(
    storage: &ScopedStorage,
    object_type: &str,
    object: &str,
) -> Result<()> {
    let (object_type, id) = named(storage, (object_type, object)).await?;
    seed_securable(storage, object_type, &id).await
}

/// [`grant`] on a catalog or schema given by name.
pub async fn grant_named(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
) -> Result<()> {
    let (object_type, id) = named(storage, object).await?;
    grant(storage, principal, privilege, (object_type, &id)).await
}

/// [`grant_again`] on a catalog or schema given by name.
pub async fn grant_named_again(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
    event: &str,
) -> Result<()> {
    let (object_type, id) = named(storage, object).await?;
    grant_again(storage, principal, privilege, (object_type, &id), event).await
}

/// [`revoke`] on a catalog or schema given by name.
pub async fn revoke_named(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
) -> Result<()> {
    let (object_type, id) = named(storage, object).await?;
    revoke(storage, principal, privilege, (object_type, &id)).await
}

/// Revokes a grant made by [`grant`].
pub async fn revoke(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
) -> Result<()> {
    revoke_again(storage, principal, privilege, object, "revoke").await
}

/// Revokes a grant that may have been revoked before. `event` tells it apart
/// from the earlier events on the same grant.
pub async fn revoke_again(
    storage: &ScopedStorage,
    principal: &str,
    privilege: &str,
    object: (&str, &str),
    event: &str,
) -> Result<()> {
    upsert_grant(
        storage,
        principal,
        privilege,
        object,
        LifecycleState::Deleted,
        event,
    )
    .await
}

/// Publishes the scope's format-capability marker. Later receipts name their caller.
pub async fn publish_marker(storage: &ScopedStorage) -> Result<()> {
    let attestation = MarkerAttestation {
        attested_by: "operator".into(),
        drain_attestation: "drained".into(),
        attested_at_ms: 1,
    };
    let marker = FormatCapabilityMarkerV1::new(storage.scope(), attestation)?;
    publish_format_marker(storage, &marker).await?;
    Ok(())
}

/// Registers `principal` and grants it `MANAGE` on the metastore, which
/// satisfies every table privilege.
pub async fn seed_metastore_admin(storage: &ScopedStorage, principal: &str) -> Result<()> {
    seed_principal(storage, principal).await?;
    let scope = ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())?;
    grant(
        storage,
        principal,
        "MANAGE",
        ("METASTORE", scope.metastore_id()),
    )
    .await
}

/// An initialized writer on the workspace's catalog, as a trusted operator
/// outside the transaction service would use it.
pub async fn catalog_writer(storage: &ScopedStorage) -> Result<CatalogWriter> {
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
    writer.initialize().await?;
    Ok(writer)
}

/// Creates `default.{schema}`, and the default catalog if needed, for the transactions under test to use.
pub async fn seed_schema(storage: &ScopedStorage, schema: &str) -> Result<()> {
    catalog_writer(storage)
        .await?
        .create_namespace(schema, None, WriteOptions::default())
        .await?;
    Ok(())
}

/// The stable ID of a catalog, `"catalog"`, or of a schema, `"catalog.schema"`,
/// in the legacy catalog.
pub async fn object_id(storage: &ScopedStorage, name: &str) -> Result<String> {
    let (catalog, schema) = match name.split_once('.') {
        Some((catalog, schema)) => (catalog, Some(schema)),
        None => (name, None),
    };
    let path = CatalogReader::new(storage.clone())
        .resolve_path(catalog, schema)
        .await?;
    let id = match schema {
        Some(_) => path.schema_id(),
        None => path.catalog_id(),
    };
    id.map(str::to_string)
        .with_context(|| format!("no catalog object named {name}"))
}

/// Creates `default.{schema}` and a principal that may use it, but holds no
/// privilege on a table and may not create one.
pub async fn seed_table_fixture(
    storage: &ScopedStorage,
    schema: &str,
    principal: &str,
) -> Result<()> {
    seed_schema(storage, schema).await?;
    seed_owner(storage).await?;
    seed_principal(storage, principal).await?;
    let catalog_id = object_id(storage, "default").await?;
    let schema_id = object_id(storage, &format!("default.{schema}")).await?;
    seed_securable(storage, "CATALOG", &catalog_id).await?;
    seed_securable(storage, "SCHEMA", &schema_id).await?;
    grant(storage, principal, "USE_CATALOG", ("CATALOG", &catalog_id)).await?;
    grant(storage, principal, "USE_SCHEMA", ("SCHEMA", &schema_id)).await
}

/// Registers a table outside the transaction service and grants `reader`
/// `SELECT` on it. Returns its stable ID.
pub async fn register_table(
    storage: &ScopedStorage,
    schema: &str,
    table: &str,
    reader: &str,
) -> Result<String> {
    let id = register_ungranted_table(storage, schema, table).await?;
    seed_securable(storage, "TABLE", &id).await?;
    grant(storage, reader, "SELECT", ("TABLE", &id)).await?;
    Ok(id)
}

/// Registers a table without touching the permission ledger. Returns its ID.
pub async fn register_ungranted_table(
    storage: &ScopedStorage,
    schema: &str,
    table: &str,
) -> Result<String> {
    Ok(catalog_writer(storage)
        .await?
        .register_table_in_schema(
            "default",
            schema,
            RegisterTableInSchemaRequest {
                name: table.to_string(),
                description: None,
                location: None,
                format: None,
                table_type: None,
                properties: None,
                columns: Vec::new(),
            },
            WriteOptions::default(),
        )
        .await?
        .id)
}

/// Resolves permissions like production, and on the first resolution drops the
/// table and registers another under its name. That resolution follows the read
/// of the table to authorize, so the table changes between check and commit.
pub struct ReplacingPermissions {
    inner: MetastorePermissionSource,
    storage: ScopedStorage,
    schema: String,
    table: String,
    armed: Mutex<bool>,
    replacement: Mutex<Option<String>>,
}

impl ReplacingPermissions {
    /// Replaces `default.{schema}.{table}` once.
    pub fn new(
        backend: Arc<dyn StorageBackend>,
        storage: ScopedStorage,
        schema: &str,
        table: &str,
    ) -> Self {
        Self {
            inner: MetastorePermissionSource::new(backend),
            storage,
            schema: schema.to_string(),
            table: table.to_string(),
            armed: Mutex::new(true),
            replacement: Mutex::new(None),
        }
    }

    /// The ID of the replacement, once it exists.
    pub fn replacement(&self) -> Option<String> {
        self.replacement.lock().expect("replacement").clone()
    }

    async fn replace(&self) -> Result<String> {
        catalog_writer(&self.storage)
            .await?
            .drop_table(&self.schema, &self.table, WriteOptions::default())
            .await?;
        // Permissions are being resolved: only the catalog may change here.
        register_ungranted_table(&self.storage, &self.schema, &self.table).await
    }
}

#[async_trait::async_trait]
impl CompiledPermissionSource for ReplacingPermissions {
    async fn compiled_permissions(
        &self,
        tenant: &str,
        workspace: &str,
    ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
        let armed = std::mem::take(&mut *self.armed.lock().expect("armed"));
        if armed {
            let replacement = self.replace().await.expect("replace the table");
            *self.replacement.lock().expect("replacement") = Some(replacement);
        }
        self.inner.compiled_permissions(tenant, workspace).await
    }
}

/// Every stored object: catalog state, ledger events, transaction records,
/// idempotency claims and lock objects.
pub async fn store_cut(backend: &Arc<dyn StorageBackend>) -> Result<BTreeMap<String, Bytes>> {
    let mut cut = BTreeMap::new();
    for object in backend.list("").await? {
        let bytes = backend.get(&object.path).await?;
        cut.insert(object.path, bytes);
    }
    Ok(cut)
}

/// IDs that must never select a transaction object.
pub fn malformed_lookup_ids(id: &str) -> [String; 6] {
    [
        format!("{id}.manifest"),
        format!("../root/{id}"),
        id.to_ascii_lowercase(),
        String::new(),
        "x".repeat(8192),
        format!("Z{}", &id[1..]),
    ]
}

/// Make the permission view unavailable on the next request.
pub async fn damage_watermarks(backend: &Arc<dyn StorageBackend>) -> Result<()> {
    let cut = store_cut(backend).await?;
    let mut damaged = 0;
    for path in cut.keys().filter(|path| path.contains("watermark")) {
        backend
            .put(
                path,
                Bytes::from_static(b"not json"),
                arco_core::storage::WritePrecondition::None,
            )
            .await?;
        damaged += 1;
    }
    assert!(damaged > 0, "the fixture ledger has watermark markers");
    Ok(())
}
