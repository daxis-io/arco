//! Request context extraction for Iceberg REST handlers.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header::HeaderName;
use axum::http::{HeaderMap, HeaderValue, Method, Request};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_core::ScopedStorage;
use arco_core::storage::StorageBackend;

use crate::error::{IcebergError, IcebergResult};

/// Header name for request IDs.
pub const REQUEST_ID_HEADER: &str = "x-request-id";

/// Per-request scope and authorization inputs supplied by trusted middleware.
#[derive(Debug, Clone)]
pub struct IcebergRequestContext {
    /// Tenant identifier.
    pub tenant: String,
    /// Workspace identifier.
    pub workspace: String,
    /// Compiled grants from the authority for this request's tenant and workspace.
    pub permissions: Option<Arc<CompiledPermissionSet>>,
    /// Request ID for tracing/correlation.
    pub request_id: String,
    /// Optional idempotency key (safe retries).
    pub idempotency_key: Option<String>,
    /// The verified principal, injected by the hosting server's
    /// authentication middleware. The standalone header-based context never
    /// sets it: a header the server did not authenticate is not a principal.
    pub user_id: Option<String>,
}

impl IcebergRequestContext {
    /// Creates tenant/workspace scoped storage for this request.
    ///
    /// # Errors
    ///
    /// Returns an error if tenant/workspace identifiers are invalid.
    pub fn scoped_storage(&self, backend: Arc<dyn StorageBackend>) -> IcebergResult<ScopedStorage> {
        ScopedStorage::new(backend, self.tenant.as_str(), self.workspace.as_str()).map_err(|err| {
            IcebergError::BadRequest {
                message: err.to_string(),
                error_type: "BadRequestException",
            }
        })
    }

    fn from_headers(headers: &HeaderMap) -> IcebergResult<Self> {
        let request_id =
            request_id_from_headers(headers).unwrap_or_else(|| ulid::Ulid::new().to_string());
        let tenant =
            header_string(headers, "X-Tenant-Id").ok_or_else(|| IcebergError::Unauthorized {
                message: "missing X-Tenant-Id header".to_string(),
            })?;
        let workspace =
            header_string(headers, "X-Workspace-Id").ok_or_else(|| IcebergError::Unauthorized {
                message: "missing X-Workspace-Id header".to_string(),
            })?;

        Ok(Self {
            tenant,
            workspace,
            permissions: None,
            request_id,
            idempotency_key: header_string(headers, "Idempotency-Key"),
            user_id: None,
        })
    }
}

fn request_id_from_headers(headers: &HeaderMap) -> Option<String> {
    header_string(headers, "X-Request-Id").or_else(|| header_string(headers, "X-Request-ID"))
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).and_then(header_value_to_string)
}

fn header_value_to_string(value: &HeaderValue) -> Option<String> {
    value.to_str().ok().map(str::to_string)
}

fn add_request_id_header(response: &mut Response, request_id: &str) {
    if let Ok(value) = HeaderValue::from_str(request_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }
}

/// Middleware that injects a request context and echoes the request ID.
pub async fn context_middleware(req: Request<Body>, next: Next) -> Response {
    if let Some(ctx) = req.extensions().get::<IcebergRequestContext>().cloned() {
        let request_id = ctx.request_id.clone();
        let mut response = next.run(req).await;
        add_request_id_header(&mut response, &request_id);
        return response;
    }

    let (mut parts, body) = req.into_parts();
    let request_id =
        request_id_from_headers(&parts.headers).unwrap_or_else(|| ulid::Ulid::new().to_string());

    if iceberg_public_route(&parts.method, parts.uri.path()) {
        let mut response = next.run(Request::from_parts(parts, body)).await;
        add_request_id_header(&mut response, &request_id);
        return response;
    }

    let ctx = match IcebergRequestContext::from_headers(&parts.headers) {
        Ok(ctx) => ctx,
        Err(err) => {
            let mut response = err.into_response();
            add_request_id_header(&mut response, &request_id);
            return response;
        }
    };

    parts.extensions.insert(ctx.clone());
    let mut response = next.run(Request::from_parts(parts, body)).await;
    add_request_id_header(&mut response, &ctx.request_id);
    response
}

fn iceberg_public_route(method: &Method, path: &str) -> bool {
    matches!(*method, Method::GET | Method::HEAD) && matches!(path, "/v1/config" | "/openapi.json")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::HeaderValue;

    #[test]
    fn test_context_from_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("X-Tenant-Id", HeaderValue::from_static("acme"));
        headers.insert("X-Workspace-Id", HeaderValue::from_static("prod"));
        headers.insert("X-User-Id", HeaderValue::from_static("untrusted"));

        let ctx = IcebergRequestContext::from_headers(&headers).expect("context");
        assert_eq!(ctx.tenant, "acme");
        assert_eq!(ctx.workspace, "prod");
        assert!(ctx.permissions.is_none());
        assert!(ctx.request_id.len() >= 26);
    }

    #[test]
    fn test_missing_tenant_header() {
        let headers = HeaderMap::new();
        let err = IcebergRequestContext::from_headers(&headers).expect_err("missing");
        assert!(matches!(err, IcebergError::Unauthorized { .. }));
    }

    #[test]
    fn public_routes_match_only_exact_router_endpoints() {
        assert!(iceberg_public_route(&Method::GET, "/v1/config"));
        assert!(iceberg_public_route(&Method::HEAD, "/openapi.json"));
        assert!(!iceberg_public_route(&Method::POST, "/v1/config"));
        assert!(!iceberg_public_route(&Method::GET, "/private/v1/config"));
        assert!(!iceberg_public_route(&Method::GET, "/catalog/openapi.json"));
    }
}
