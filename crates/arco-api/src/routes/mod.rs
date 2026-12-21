//! HTTP route handlers.

pub mod browser;
pub(crate) mod catalog_authority;
pub(crate) mod catalog_authz;
pub mod catalogs;
pub mod control_store;
pub mod delta;
pub mod lineage;
pub(crate) mod managed_delta_named;
pub mod manifests;
pub mod namespaces;
pub mod orchestration;
pub(crate) mod pagination;
pub(crate) mod storage_governance;
pub mod tables;
pub mod tasks;
pub mod transactions;

use std::sync::Arc;

use axum::Router;

use crate::server::AppState;

/// `/api/v1` routes (authenticated).
pub fn api_v1_routes() -> Router<Arc<AppState>> {
    Router::new()
        .merge(catalogs::routes())
        .merge(namespaces::routes())
        .merge(tables::routes())
        .merge(lineage::routes())
        .merge(browser::routes())
        .merge(delta::routes())
        .merge(managed_delta_named::routes())
        .merge(storage_governance::routes())
        .merge(orchestration::routes())
        .merge(transactions::routes())
        .merge(manifests::routes())
}

/// Operator-only `/internal` routes (authenticated, default off): the
/// control-store operations and the Delta coordinator root migration.
///
/// Mounted by the server only when
/// [`crate::config::Config::control_store_operator_endpoints`] is enabled, so
/// the routes do not exist — and requests 404 — in the default posture.
pub fn internal_operator_routes() -> Router<Arc<AppState>> {
    control_store::routes().merge(delta::root_migration::routes())
}

/// `/api/v1` task callback routes (task-authenticated).
pub fn api_task_routes() -> Router<Arc<AppState>> {
    tasks::routes()
}
