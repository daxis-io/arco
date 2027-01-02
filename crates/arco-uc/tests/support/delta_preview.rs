//! Table grants and trusted request context for Delta preview integration tests.

use std::sync::Arc;

use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
use arco_catalog::authz::privileges::Privilege;
use arco_core::ScopedStorage;
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::{UnityCatalogState, unity_catalog_router};
use axum::Router;
use uuid::Uuid;

#[path = "object_ids.rs"]
mod object_ids;

const PRINCIPAL: &str = "user_delta_preview";

/// A router whose principal may use the schema `prod.analytics` and holds
/// `privileges` on each of `table_ids`.
pub async fn router_with_table_privileges(
    storage: &ScopedStorage,
    table_ids: &[&str],
    privileges: &[Privilege],
) -> Router {
    let row = |object_id: &str, object_type: &str, privilege| CompiledPermissionRow {
        principal_id: PRINCIPAL.to_string(),
        object_id: object_id.to_string(),
        object_type: object_type.to_string(),
        privilege,
        source: "grant".to_string(),
        source_grant_id: Some(format!("grant-{object_id}-{privilege}")),
        source_principal_id: PRINCIPAL.to_string(),
        source_object_id: object_id.to_string(),
        inheritance_path: object_id.to_string(),
        grant_option: false,
        group_snapshot_version: "test-groups".to_string(),
    };
    let (catalog_id, schema_id) =
        object_ids::catalog_and_schema(storage, "prod", "analytics").await;
    let mut rows = vec![
        row(&catalog_id, "CATALOG", Privilege::UseCatalog),
        row(&schema_id, "SCHEMA", Privilege::UseSchema),
    ];
    for table_id in table_ids {
        for privilege in privileges {
            rows.push(row(table_id, "TABLE", *privilege));
        }
    }

    let permissions = CompiledPermissionSet::new("test-ledger", "test-groups", true, rows);
    unity_catalog_router(
        UnityCatalogState::new(Arc::clone(storage.backend()))
            .with_compiled_permissions(permissions),
    )
}

pub fn trusted_context(
    tenant: &str,
    workspace: &str,
    idempotency_key: Option<&str>,
    request_id: Option<&str>,
) -> UnityCatalogRequestContext {
    UnityCatalogRequestContext {
        tenant: tenant.to_string(),
        workspace: workspace.to_string(),
        request_id: request_id.map_or_else(|| Uuid::now_v7().to_string(), str::to_string),
        user_id: Some(PRINCIPAL.to_string()),
        idempotency_key: idempotency_key.map(str::to_string),
    }
}
