//! Unity Catalog facade router setup.

use axum::Router;
use axum::error_handling::HandleErrorLayer;
use axum::extract::{Extension, OriginalUri};
use axum::http::{Method, StatusCode, Uri};
use axum::middleware;
use tower::ServiceBuilder;
use tower::limit::ConcurrencyLimitLayer;
use tower::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

use crate::context::context_middleware;
use crate::error::{UnityCatalogError, UnityCatalogErrorDetail, UnityCatalogErrorResponse};
use crate::routes;
use crate::state::{GovernedCatalogReadConfig, UnityCatalogState};

/// Creates the native event stream router for an authenticated ingress.
pub fn event_stream_router(state: UnityCatalogState) -> Router {
    routes::event_streams::routes()
        .layer(middleware::from_fn(context_middleware))
        .with_state(state)
}

/// Creates the native hourly usage owner routes for authenticated ingress.
pub fn usage_router(state: UnityCatalogState) -> Router {
    routes::usage::routes()
        .layer(middleware::from_fn(context_middleware))
        .with_state(state)
}

/// Creates the Unity Catalog facade router.
pub fn unity_catalog_router(state: UnityCatalogState) -> Router {
    let mut router = Router::new()
        .route(
            "/openapi.json",
            axum::routing::get(routes::openapi::get_openapi_json),
        )
        .merge(routes::catalogs::routes())
        .merge(routes::schemas::routes())
        .merge(routes::tables::routes())
        .merge(routes::permissions::routes())
        .merge(routes::storage_credentials::routes())
        .merge(routes::external_locations::routes())
        .merge(routes::credentials::routes())
        .merge(routes::delta_commits::routes())
        .merge(routes::delta::config::routes());

    if state.config.table_reads_enabled {
        router = router.merge(routes::table_reads::routes());
    }
    if state.config.activity_events_enabled {
        router = router.merge(routes::event_streams::activity_routes());
    }

    with_common_layers(router.fallback(not_found), state)
}

/// Creates the bounded governed table serving router.
///
/// The caller supplies verified bearer identity and validates the profile at startup.
pub fn governed_catalog_read_router(
    state: UnityCatalogState,
    profile: GovernedCatalogReadConfig,
) -> Router {
    let mut router = routes::table_reads::routes().merge(routes::table_reads::discovery_routes());
    if state.config.table_reads_enabled && !profile.delta_preview_table_ids.is_empty() {
        router = router.merge(routes::table_reads::preview_routes());
    }
    with_common_layers(router.layer(Extension(std::sync::Arc::new(profile))), state)
}

fn with_common_layers(router: Router<UnityCatalogState>, state: UnityCatalogState) -> Router {
    let router = router
        .layer(middleware::from_fn(context_middleware))
        .layer(TraceLayer::new_for_http());

    let router = match state.config.concurrency_limit {
        Some(limit) => router.layer(ConcurrencyLimitLayer::new(limit)),
        None => router,
    };

    let router = match state.config.request_timeout {
        Some(timeout) => router.layer(
            ServiceBuilder::new()
                .layer(HandleErrorLayer::new(handle_timeout_error))
                .layer(TimeoutLayer::new(timeout)),
        ),
        None => router,
    };

    router.with_state(state)
}

async fn not_found(method: Method, uri: Uri, original_uri: OriginalUri) -> UnityCatalogError {
    let display_path = original_uri.0.path();
    if let Some(message) =
        crate::support::unsupported_message_for_display(&method, uri.path(), display_path)
    {
        return UnityCatalogError::NotImplemented { message };
    }
    UnityCatalogError::NotFound {
        message: format!("route not found: {display_path}"),
    }
}

async fn handle_timeout_error(
    _err: tower::BoxError,
) -> (StatusCode, axum::Json<UnityCatalogErrorResponse>) {
    let response = UnityCatalogErrorResponse {
        error: UnityCatalogErrorDetail {
            error_code: "SERVICE_UNAVAILABLE".to_string(),
            message: "Request timed out".to_string(),
        },
    };
    (StatusCode::SERVICE_UNAVAILABLE, axum::Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::UnityCatalogConfig;
    use arco_core::storage::MemoryBackend;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn test_router_creation() {
        let storage = Arc::new(MemoryBackend::new());
        let state = UnityCatalogState::new(storage);
        let _router = unity_catalog_router(state);
    }

    #[test]
    fn test_router_with_timeout_and_concurrency() {
        let storage = Arc::new(MemoryBackend::new());
        let config = UnityCatalogConfig {
            request_timeout: Some(Duration::from_secs(30)),
            concurrency_limit: Some(100),
            ..UnityCatalogConfig::default()
        };
        let state = UnityCatalogState::with_config(storage, config);
        let _router = unity_catalog_router(state);
    }
}
