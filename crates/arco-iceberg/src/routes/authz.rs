//! Object authorization using the request scope's compiled catalog grants.

use arco_catalog::authz::decision::{AuthzDecision, AuthzRequest, DecisionOutcome};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::error::CatalogError;
use arco_catalog::{CatalogAuthority, Table};

use crate::context::IcebergRequestContext;
use crate::error::{IcebergError, IcebergResult};
use crate::routes::utils::is_iceberg_table;

const CATALOG: &str = "default";

pub(super) type ObjectAuthorization = (AuthzRequest, AuthzDecision);

pub(super) fn denied() -> IcebergError {
    IcebergError::Forbidden {
        message: "Insufficient Iceberg object privileges".to_string(),
    }
}

pub(super) fn require_catalog(
    ctx: &IcebergRequestContext,
    privilege: Privilege,
) -> IcebergResult<()> {
    require(ctx, CATALOG, "CATALOG", privilege).map(|_| ())
}

pub(super) fn require_namespace(
    ctx: &IcebergRequestContext,
    namespace: &str,
    privilege: Privilege,
) -> IcebergResult<ObjectAuthorization> {
    require(ctx, &format!("{CATALOG}.{namespace}"), "SCHEMA", privilege)
}

pub(super) fn can_discover_table(ctx: &IcebergRequestContext, table: &Table) -> bool {
    is_iceberg_table(table.format.as_deref())
        && [Privilege::Select, Privilege::Browse]
            .into_iter()
            .any(|privilege| require(ctx, &table.id, "TABLE", privilege).is_ok())
}

pub(super) async fn require_table(
    ctx: &IcebergRequestContext,
    catalog: &CatalogAuthority,
    namespace: &str,
    name: &str,
    privilege: Privilege,
) -> IcebergResult<(Table, ObjectAuthorization)> {
    ctx.principal.as_ref().ok_or_else(denied)?;
    ctx.permissions
        .as_deref()
        .filter(|view| view.fresh)
        .ok_or_else(denied)?;
    let table = match catalog.get_native_table(namespace, name).await {
        Ok(Some(table)) => table,
        Ok(None) | Err(CatalogError::NotFound { .. }) => return Err(denied()),
        Err(err) => return Err(err.into()),
    };

    let authorization = require(ctx, &table.id, "TABLE", privilege)?;
    if !is_iceberg_table(table.format.as_deref()) {
        return Err(IcebergError::table_not_found(namespace, name));
    }
    Ok((table, authorization))
}

pub(super) fn require(
    ctx: &IcebergRequestContext,
    object_id: &str,
    object_type: &str,
    privilege: Privilege,
) -> IcebergResult<ObjectAuthorization> {
    let principal = ctx
        .principal
        .as_deref()
        .filter(|principal| !principal.is_empty())
        .ok_or_else(denied)?;
    let permissions = ctx.permissions.as_deref().ok_or_else(denied)?;
    let request = AuthzRequest::new(principal, object_id, object_type, privilege)
        .with_request_id(&ctx.request_id);
    let decision = AuthzDecision::evaluate(&request, permissions);
    if decision.outcome != DecisionOutcome::Allow {
        return Err(denied());
    }
    Ok((request, decision))
}
