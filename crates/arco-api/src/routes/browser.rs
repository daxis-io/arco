//! Browser URL minting routes.
//!
//! Provides signed URL minting for client-side Parquet reads.
//!
//! ## Security Design
//!
//! This endpoint is the bridge between the API and browser-based query engines.
//! Key security invariants:
//!
//! 1. **Manifest-driven allowlist**: Only paths in `SnapshotInfo.files` are mintable
//! 2. **No ledger access**: Ledger paths are never mintable (internal)
//! 3. **No manifest access**: Manifest paths are never mintable (metadata leak)
//! 4. **No internal artifacts**: `commits.parquet` is never mintable because it
//!    contains private commit-authority columns
//! 5. **Tenant scoping**: All paths are scoped to auth context tenant/workspace
//! 6. **TTL bounded**: Maximum 1 hour, default 15 minutes
//! 7. **No data proxying**: Only URLs returned, never actual data
//! 8. **Work bounded**: At most 25 submitted paths, deduplicated before signing
//!
//! ## Log Redaction Policy
//!
//! **CRITICAL**: Signed URLs are secrets and MUST NOT appear in logs.
//!
//! The following data is considered sensitive and is NOT logged:
//! - `req.paths` - May contain sensitive file paths or naming patterns
//! - `response.urls` - Contains signed URLs with query string credentials
//!
//! Only safe metadata is logged: tenant, workspace, domain, path count, TTL.
//!
//! For internal handling of sensitive URL data, use `crate::redaction::RedactedUrl`.
//!
//! ## Routes
//!
//! - `POST /browser/urls` - Mint signed URLs for snapshot files

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use arco_catalog::CatalogAuthorityKind;
use arco_catalog::reader::MAX_SNAPSHOT_URL_TTL_SECONDS;
use arco_core::CatalogDomain;
use arco_uc::catalog_access::CatalogAccess;

use crate::context::RequestContext;
use crate::error::ApiError;
use crate::error::ApiErrorBody;
use crate::rate_limit::RateLimitResult;
use crate::routes::catalog_authz::TableReadView;
use crate::server::AppState;

/// Default TTL for signed URLs (15 minutes).
const DEFAULT_TTL_SECONDS: u64 = 900;
/// Maximum number of paths accepted in one request.
const MAX_MINT_PATHS: usize = 25;
/// Maximum JSON body accepted by the URL-minting route.
const MAX_MINT_REQUEST_BYTES: usize = 128 * 1024;

/// Request to mint signed URLs.
#[derive(Debug, Deserialize, ToSchema)]
pub struct MintUrlsRequest {
    /// Catalog domain (e.g., "catalog", "lineage").
    pub domain: String,
    /// Paths to mint URLs for (must be in manifest allowlist).
    /// At most 25 paths may be submitted; duplicates yield one URL.
    pub paths: Vec<String>,
    /// Optional TTL in seconds (max 3600, default 900).
    pub ttl_seconds: Option<u64>,
}

/// Response with signed URLs.
#[derive(Debug, Serialize, ToSchema)]
pub struct MintUrlsResponse {
    /// Signed URLs keyed by path.
    pub urls: Vec<SignedUrl>,
    /// TTL used for all URLs.
    pub ttl_seconds: u64,
}

/// A single signed URL.
#[derive(Debug, Serialize, ToSchema)]
pub struct SignedUrl {
    /// Original path requested.
    pub path: String,
    /// Signed URL (valid for TTL).
    pub url: String,
}

/// Creates browser routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/browser/urls", post(mint_urls))
        .layer(DefaultBodyLimit::max(MAX_MINT_REQUEST_BYTES))
}

/// Mint signed URLs for browser-based reads.
///
/// POST /api/v1/browser/urls
///
/// ## Security
///
/// - Catalog, lineage and search require metastore SELECT. Executions uses workspace access.
/// - Only paths in the current manifest's `SnapshotInfo.files` are mintable
/// - Ledger and manifest paths are rejected
/// - Cross-tenant paths are rejected (tenant scoping)
/// - Path traversal attempts are rejected
/// - TTL is bounded to maximum 1 hour
#[utoipa::path(
    post,
    path = "/api/v1/browser/urls",
    tag = "browser",
    request_body = MintUrlsRequest,
    responses(
        (status = 200, description = "Signed URLs minted", body = MintUrlsResponse),
        (status = 400, description = "Bad request", body = ApiErrorBody),
        (status = 401, description = "Unauthorized", body = ApiErrorBody),
        (status = 403, description = "Forbidden", body = ApiErrorBody),
        (status = 404, description = "Snapshot hidden or missing", body = ApiErrorBody),
        (status = 500, description = "Internal error", body = ApiErrorBody),
        (status = 503, description = "Authorization view or catalog projection unavailable", body = ApiErrorBody),
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn mint_urls(
    ctx: RequestContext,
    State(state): State<Arc<AppState>>,
    Json(req): Json<MintUrlsRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let domain = match parse_domain(&req.domain) {
        Ok(d) => d,
        Err(e) => {
            crate::audit::emit_url_mint_deny(
                state.audit(),
                &ctx,
                &req.domain,
                crate::audit::REASON_UNKNOWN_DOMAIN,
                &state.config.audit,
            );
            return Err(e);
        }
    };

    // Authorize the whole domain before projection status, path checks or additional quota.
    if domain != CatalogDomain::Executions {
        require_snapshot_access(&state, &ctx, &req.domain).await?;
    }

    if domain == CatalogDomain::Catalog
        && state
            .catalog_authority_bindings()
            .resolve(&ctx.tenant, &ctx.workspace)
            == CatalogAuthorityKind::ControlV1
    {
        return Err(ApiError::catalog_projection_unavailable());
    }

    // Bound TTL
    let ttl_seconds = req
        .ttl_seconds
        .unwrap_or(DEFAULT_TTL_SECONDS)
        .min(u64::from(MAX_SNAPSHOT_URL_TTL_SECONDS));
    let ttl = Duration::from_secs(ttl_seconds);

    let paths = prepare_mint_paths(&req, state.as_ref(), &ctx)?;
    reserve_minting_quota(state.as_ref(), &ctx, &req.domain, paths.len()).await?;

    tracing::info!(
        tenant = %ctx.tenant,
        workspace = %ctx.workspace,
        domain = %req.domain,
        paths_count = req.paths.len(),
        unique_paths_count = paths.len(),
        ttl_seconds = ttl_seconds,
        // DO NOT log: req.paths (may contain sensitive data)
        // DO NOT log: response.urls (contains signed URLs)
        "Minting browser URLs"
    );

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;
    let reader = arco_catalog::CatalogReader::new(storage);

    // Get mintable paths from manifest. Defense in depth: internal
    // projection-only artifacts never enter the mint allowlist, so even a
    // request that slips past the explicit refusal above cannot pass the
    // membership check.
    let mintable = reader
        .get_mintable_paths(domain)
        .await
        .map_err(ApiError::from)?;
    let mintable_set: HashSet<String> = mintable
        .into_iter()
        .filter(|path| !is_projection_only_artifact(path))
        .collect();

    // Validate ALL requested paths are in allowlist
    for path in &paths {
        if !mintable_set.contains(path) {
            crate::audit::emit_url_mint_deny(
                state.audit(),
                &ctx,
                &req.domain,
                crate::audit::REASON_NOT_IN_ALLOWLIST,
                &state.config.audit,
            );
            return Err(ApiError::forbidden(format!(
                "Path not in manifest allowlist: {path}"
            )));
        }
    }

    // Mint signed URLs
    let signed = reader
        .mint_signed_urls_with_allowlist(paths, &mintable_set, ttl)
        .await
        .map_err(ApiError::from)?;

    // Record metrics for signed URL minting
    crate::metrics::record_signed_urls_minted(signed.len());
    crate::audit::emit_url_mint_allow(
        state.audit(),
        &ctx,
        &req.domain,
        signed.len(),
        &state.config.audit,
    );

    let urls = signed
        .into_iter()
        .map(|s| SignedUrl {
            path: s.path,
            url: s.url,
        })
        .collect();

    Ok((StatusCode::OK, Json(MintUrlsResponse { urls, ttl_seconds })))
}

async fn require_snapshot_access(
    state: &AppState,
    ctx: &RequestContext,
    domain: &str,
) -> Result<(), ApiError> {
    let deny = |reason: &str| {
        crate::audit::emit_url_mint_deny(state.audit(), ctx, domain, reason, &state.config.audit);
    };
    let view = TableReadView::resolve(state, ctx)
        .await
        .inspect_err(|err| deny(&err.code().to_ascii_lowercase()))?;
    if !view.allows(&CatalogAccess::select_metastore()) {
        deny(crate::audit::REASON_METASTORE_SELECT_REQUIRED);
        return Err(ApiError::not_found("Snapshot not found"));
    }
    Ok(())
}

fn prepare_mint_paths(
    req: &MintUrlsRequest,
    state: &AppState,
    ctx: &RequestContext,
) -> Result<Vec<String>, ApiError> {
    if req.paths.len() > MAX_MINT_PATHS {
        crate::audit::emit_url_mint_deny(
            state.audit(),
            ctx,
            &req.domain,
            crate::audit::REASON_TOO_MANY_PATHS,
            &state.config.audit,
        );
        return Err(ApiError::bad_request(format!(
            "At most {MAX_MINT_PATHS} paths may be submitted per request"
        )));
    }

    let paths = dedup_paths(&req.paths);
    for path in &paths {
        if let Err(err) = arco_core::ScopedStorage::validate_path(path) {
            crate::audit::emit_url_mint_deny(
                state.audit(),
                ctx,
                &req.domain,
                crate::audit::REASON_PATH_TRAVERSAL,
                &state.config.audit,
            );
            return Err(ApiError::forbidden(format!("Invalid path '{path}': {err}")));
        }
    }
    for path in &paths {
        if is_projection_only_artifact(path) {
            crate::audit::emit_url_mint_deny(
                state.audit(),
                ctx,
                &req.domain,
                crate::audit::REASON_INTERNAL_ARTIFACT,
                &state.config.audit,
            );
            return Err(ApiError::projection_only_artifact(format!(
                "'{path}' is an internal artifact with private columns and cannot be minted"
            )));
        }
    }
    Ok(paths)
}

async fn reserve_minting_quota(
    state: &AppState,
    ctx: &RequestContext,
    domain: &str,
    unique_path_count: usize,
) -> Result<(), ApiError> {
    let additional_paths = u32::try_from(unique_path_count.saturating_sub(1))
        .map_err(|_| ApiError::bad_request("Too many unique paths"))?;
    let RateLimitResult::Limited {
        limit,
        retry_after_secs,
    } = state
        .rate_limit()
        .check_url_minting_additional_paths(&ctx.tenant, additional_paths)
        .await
    else {
        return Ok(());
    };

    crate::metrics::record_rate_limit_hit("/api/v1/browser/urls");
    crate::audit::emit_url_mint_deny(
        state.audit(),
        ctx,
        domain,
        crate::audit::REASON_RATE_LIMITED,
        &state.config.audit,
    );
    Err(ApiError::from_status_and_message(
        StatusCode::TOO_MANY_REQUESTS.as_u16(),
        format!("URL minting limit of {limit} physical paths per minute exceeded"),
    )
    .with_retry_after(retry_after_secs.max(1)))
}

/// Collapses duplicate paths while preserving first-seen order.
fn dedup_paths(paths: &[String]) -> Vec<String> {
    let mut seen = HashSet::with_capacity(paths.len());
    paths
        .iter()
        .filter(|path| seen.insert(path.as_str()))
        .cloned()
        .collect()
}
/// Returns true for snapshot artifacts whose raw bytes must never be minted.
///
/// `commits.parquet` carries the private commit-authority witness columns
/// that are not available through public catalog reads. The classification
/// lives in the catalog reader, which filters these artifacts out of every
/// mint allowlist; this route adds a typed refusal.
fn is_projection_only_artifact(path: &str) -> bool {
    arco_catalog::is_projection_only_artifact(path)
}
/// Parse domain string to `CatalogDomain`.
fn parse_domain(domain: &str) -> Result<CatalogDomain, ApiError> {
    match domain.to_lowercase().as_str() {
        "catalog" => Ok(CatalogDomain::Catalog),
        "lineage" => Ok(CatalogDomain::Lineage),
        "executions" => Ok(CatalogDomain::Executions),
        "search" => Ok(CatalogDomain::Search),
        _ => Err(ApiError::bad_request(format!("Unknown domain: {domain}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use tower::util::ServiceExt;

    use crate::config::Config;
    use crate::server::AppState;

    #[tokio::test]
    async fn mint_urls_rejects_encoded_path_traversal_sequences() {
        let config = Config {
            debug: true,
            ..Default::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        let storage = arco_core::ScopedStorage::new(
            state.storage_backend().expect("backend"),
            "acme",
            "analytics",
        )
        .expect("storage");
        arco_test_utils::seed_metastore_admin(&storage, "user_admin").await;
        let app = routes().with_state(state);

        let body = serde_json::json!({
            "domain": "catalog",
            "paths": ["catalog/%2e%2e/secret.parquet"],
            "ttlSeconds": 300
        })
        .to_string();

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/browser/urls")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-tenant-id", "acme")
                    .header("x-workspace-id", "analytics")
                    .header("x-user-id", "user_admin")
                    .body(Body::from(body))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn mint_urls_rejects_bodies_over_explicit_limit() {
        let config = Config {
            debug: true,
            ..Config::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));
        let app = routes().with_state(state);

        let body = serde_json::json!({
            "domain": "catalog",
            "paths": ["a".repeat(MAX_MINT_REQUEST_BYTES + 1)],
            "ttlSeconds": 300
        })
        .to_string();
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/browser/urls")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-tenant-id", "acme")
                    .header("x-workspace-id", "analytics")
                    .body(Body::from(body))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }
}
