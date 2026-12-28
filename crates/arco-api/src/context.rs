//! Request context extraction and authentication middleware.
//!
//! In debug mode, tenant/workspace are supplied via headers for local development.
//! In production mode, tenant/workspace are extracted from a verified JWT. A user
//! identifier claim is also required (default `sub`, configurable via
//! `ARCO_JWT_USER_CLAIM`). Group memberships are optionally extracted from a
//! configured claim (default `groups`, configurable via `ARCO_JWT_GROUPS_CLAIM`).

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::FromRequestParts;
use axum::extract::State;
use axum::http::header::HeaderName;
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Request};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde_json::Value;
use tracing::warn;
use ulid::Ulid;

use arco_core::ScopedStorage;
use arco_core::storage::StorageBackend;

use crate::error::ApiError;
use crate::server::AppState;

/// Header name for request IDs.
pub const REQUEST_ID_HEADER: &str = "x-request-id";

/// Per-request context derived from authentication and headers.
#[derive(Debug, Clone)]
pub struct RequestContext {
    /// Tenant identifier.
    pub tenant: String,
    /// Workspace identifier.
    pub workspace: String,
    /// Optional user identifier (from JWT or debug headers).
    pub user_id: Option<String>,
    /// Group memberships for the principal (from JWT or debug headers).
    pub groups: Vec<String>,
    /// Request ID for tracing/correlation.
    pub request_id: String,
    /// Optional idempotency key (safe retries).
    pub idempotency_key: Option<String>,
}

impl RequestContext {
    /// Creates tenant/workspace scoped storage for this request.
    ///
    /// # Errors
    ///
    /// Returns an error if tenant/workspace identifiers are invalid.
    pub fn scoped_storage(
        &self,
        backend: Arc<dyn StorageBackend>,
    ) -> arco_core::Result<ScopedStorage> {
        ScopedStorage::new(backend, self.tenant.as_str(), self.workspace.as_str())
    }
}

impl RequestContext {
    /// The verified caller of a catalog write (ADR-045 section 1.1), when the
    /// request has a principal.
    ///
    /// The principal is the authenticated subject: the verified token's
    /// principal claim, or the debug header in dev posture. The scope is the
    /// request's tenant and workspace on the workspace compatibility pilot.
    /// The caller decides no allow or deny: it makes writes record the
    /// principal as actor and owner and bind replayable records.
    #[must_use]
    pub fn catalog_caller(&self) -> Option<arco_catalog::authz::enforce::CatalogCaller> {
        arco_catalog::authz::ownership::workspace_request_caller(
            &self.tenant,
            &self.workspace,
            self.user_id.as_deref(),
            &self.request_id,
        )
    }
}

/// Catalog write options carrying the request's caller and the server's
/// decision sink (ADR-045 phase P2). They change no allow or deny decision.
pub(crate) fn catalog_write_options(
    state: &AppState,
    ctx: &RequestContext,
) -> arco_catalog::WriteOptions {
    let options =
        arco_catalog::WriteOptions::default().with_decision_sink(state.catalog_decision_sink());
    match ctx.catalog_caller() {
        Some(caller) => options.with_caller(caller),
        None => options,
    }
}

pub(crate) fn request_context_from_headers(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<RequestContext, ApiError> {
    let debug_allowed = state.config.debug && state.config.posture.is_dev();
    request_context(headers, state, debug_allowed)
}

fn request_context(
    headers: &HeaderMap,
    state: &AppState,
    debug_allowed: bool,
) -> Result<RequestContext, ApiError> {
    let request_id = request_id_from_headers(headers).unwrap_or_else(|| Ulid::new().to_string());
    let idempotency_key = header_string(headers, "Idempotency-Key");

    let (tenant, workspace, user_id, groups) = if debug_allowed {
        let tenant = header_string(headers, "X-Tenant-Id").ok_or_else(|| {
            ApiError::unauthorized("missing X-Tenant-Id header (debug mode)")
                .with_request_id(request_id.clone())
        })?;
        let workspace = header_string(headers, "X-Workspace-Id").ok_or_else(|| {
            ApiError::unauthorized("missing X-Workspace-Id header (debug mode)")
                .with_request_id(request_id.clone())
        })?;
        let user_id = user_id_from_headers(headers);
        let groups = groups_from_headers(headers);
        (tenant, workspace, user_id, groups)
    } else {
        extract_from_jwt(headers, state, &request_id)?
    };

    if state
        .worker_pull_pilot()
        .is_some_and(|pilot| !pilot.matches(&tenant, &workspace))
    {
        return Err(ApiError::not_found("workspace not found").with_request_id(request_id));
    }
    let tenant = normalize_scope_id(&tenant, "tenant_id", &request_id)?;
    let workspace = normalize_scope_id(&workspace, "workspace_id", &request_id)?;

    Ok(RequestContext {
        tenant,
        workspace,
        user_id,
        groups,
        request_id,
        idempotency_key,
    })
}

#[async_trait]
impl FromRequestParts<Arc<AppState>> for RequestContext {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        if let Some(existing) = parts.extensions.get::<Self>() {
            return Ok(existing.clone());
        }

        let ctx = request_context_from_headers(&parts.headers, state)?;
        parts.extensions.insert(ctx.clone());
        Ok(ctx)
    }
}

/// The caller of one request, with proof of who vouched for it.
///
/// Enforcing authorization needs the issuer and claim behind a principal, not
/// only its ID. This extractor verifies the request's own credentials instead
/// of trusting a [`RequestContext`] that other server code may have built. The
/// fields are private and extraction is the only constructor.
///
/// The identity always comes from a verified token: its issuer and the
/// configured principal claim. Identity headers are ignored, in debug mode
/// too, so local use of an enforcing route needs a signed token. The server
/// must be configured with both an issuer and an audience, so a token minted
/// for another service is refused.
#[derive(Debug, Clone)]
pub struct VerifiedCaller {
    tenant: String,
    workspace: String,
    principal: String,
    request_id: String,
    identity: arco_catalog::authz::decision::IdentityBinding,
}

impl VerifiedCaller {
    /// The catalog caller for `scope`, which the server's configuration chose.
    ///
    /// # Errors
    ///
    /// Refuses a scope of another tenant or workspace than the credentials.
    pub fn for_scope(
        &self,
        scope: &arco_core::ControlPlaneScope,
    ) -> Result<arco_catalog::authz::enforce::CatalogCaller, ApiError> {
        if scope.tenant_id() != self.tenant || scope.workspace_id() != self.workspace {
            return Err(ApiError::forbidden("caller_scope_mismatch")
                .with_request_id(self.request_id.clone()));
        }
        Ok(arco_catalog::authz::enforce::CatalogCaller::new(
            &self.principal,
            scope.clone(),
            Some(self.identity.clone()),
        )
        .with_client_request_id(&self.request_id))
    }
}

#[async_trait]
impl FromRequestParts<Arc<AppState>> for VerifiedCaller {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let ctx = request_context(&parts.headers, state, false)?;
        // Keep the ID the middleware already issued, for correlation only.
        let request_id = parts
            .extensions
            .get::<RequestContext>()
            .map_or(ctx.request_id, |existing| existing.request_id.clone());
        let refused =
            |reason: &str| ApiError::forbidden(reason).with_request_id(request_id.clone());
        let identity = identity_configuration(&state.config)
            .ok_or_else(|| refused("identity_not_verifiable"))?;
        let principal = ctx
            .user_id
            .filter(|id| !id.is_empty())
            .ok_or_else(|| refused("unauthenticated_principal"))?;
        Ok(Self {
            tenant: ctx.tenant,
            workspace: ctx.workspace,
            principal,
            identity,
            request_id,
        })
    }
}

/// The identity configuration tokens are verified with. Token extraction
/// requires the token's issuer to equal the configured one, so the configured
/// issuer is the verified issuer.
pub(crate) fn identity_configuration(
    config: &crate::config::Config,
) -> Option<arco_catalog::authz::decision::IdentityBinding> {
    use arco_catalog::authz::decision::IdentityBinding;

    let configured =
        |value: Option<&str>| value.filter(|value| !value.is_empty()).map(str::to_owned);
    configured(config.jwt.audience.as_deref())?;
    let issuer = configured(config.jwt.issuer.as_deref())?;
    Some(IdentityBinding::new(issuer, &config.jwt.user_claim))
}

fn extract_from_jwt(
    headers: &HeaderMap,
    state: &AppState,
    request_id: &str,
) -> Result<(String, String, Option<String>, Vec<String>), ApiError> {
    let token = bearer_token(headers)
        .ok_or_else(|| ApiError::missing_auth().with_request_id(request_id.to_string()))?;

    let (decoding_key, algorithm) = jwt_decoding_key(&state.config.jwt, request_id)?;
    let mut validation = Validation::new(algorithm);
    validation.validate_nbf = true;

    if let Some(iss) = state.config.jwt.issuer.as_deref() {
        validation.set_issuer(&[iss]);
    }
    if let Some(aud) = state.config.jwt.audience.as_deref() {
        validation.set_audience(&[aud]);
    }

    let data = jsonwebtoken::decode::<Value>(&token, &decoding_key, &validation)
        .map_err(|_| ApiError::invalid_token().with_request_id(request_id.to_string()))?;

    let Some(obj) = data.claims.as_object() else {
        return Err(ApiError::invalid_token().with_request_id(request_id.to_string()));
    };

    if state.config.jwt.issuer.is_some() {
        require_issuer_claim(obj, request_id)?;
    }
    if state.config.jwt.audience.is_some() {
        require_audience_claim(obj, request_id)?;
    }

    let tenant = extract_required_claim(obj, &state.config.jwt.tenant_claim, request_id)?;
    let workspace = extract_required_claim(obj, &state.config.jwt.workspace_claim, request_id)?;
    let user_id = extract_required_claim(obj, &state.config.jwt.user_claim, request_id)?;
    let groups = extract_groups_claim(obj, &state.config.jwt.groups_claim, request_id)?;

    Ok((tenant, workspace, Some(user_id), groups))
}

fn normalize_scope_id(raw: &str, field: &str, request_id: &str) -> Result<String, ApiError> {
    let normalized = raw.to_ascii_lowercase();

    if raw != normalized {
        warn!(
            field = field,
            raw = raw,
            normalized = normalized,
            "normalized non-canonical scope id"
        );
    }

    if normalized.is_empty() {
        return Err(ApiError::bad_request(format!("{field} cannot be empty"))
            .with_request_id(request_id.to_string()));
    }

    if normalized.contains('/') || normalized.contains('\\') {
        return Err(
            ApiError::bad_request(format!("{field} cannot contain path separators"))
                .with_request_id(request_id.to_string()),
        );
    }

    if normalized.contains('\n') || normalized.contains('\r') || normalized.contains('\0') {
        return Err(
            ApiError::bad_request(format!("{field} cannot contain control characters"))
                .with_request_id(request_id.to_string()),
        );
    }

    if !normalized
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
    {
        return Err(ApiError::bad_request(format!(
            "{field} contains invalid characters (allowed: a-z, 0-9, '-', '_')"
        ))
        .with_request_id(request_id.to_string()));
    }

    Ok(normalized)
}

/// Whether the server has exactly one token verification key that can be used.
pub(crate) fn has_usable_jwt_key(jwt: &crate::config::JwtConfig) -> bool {
    let empty_secret = jwt
        .hs256_secret
        .as_ref()
        .is_some_and(|secret| secret.expose_str().trim().is_empty());
    !empty_secret && jwt_decoding_key(jwt, "startup").is_ok()
}

fn jwt_decoding_key(
    jwt: &crate::config::JwtConfig,
    request_id: &str,
) -> Result<(DecodingKey, Algorithm), ApiError> {
    match (
        jwt.hs256_secret
            .as_ref()
            .map(arco_core::Redacted::expose_str),
        jwt.rs256_public_key_pem
            .as_ref()
            .map(arco_core::Redacted::expose_str),
    ) {
        (Some(secret), None) => Ok((
            DecodingKey::from_secret(secret.as_bytes()),
            Algorithm::HS256,
        )),
        (None, Some(pem)) => DecodingKey::from_rsa_pem(pem.as_bytes())
            .map(|key| (key, Algorithm::RS256))
            .map_err(|e| {
                ApiError::internal(format!("failed to parse jwt.rs256_public_key_pem: {e}"))
                    .with_request_id(request_id.to_string())
            }),
        (Some(_), Some(_)) => Err(ApiError::internal(
            "jwt.hs256_secret and jwt.rs256_public_key_pem are mutually exclusive",
        )
        .with_request_id(request_id.to_string())),
        (None, None) => Err(ApiError::internal(
            "jwt.hs256_secret or jwt.rs256_public_key_pem is required when debug=false",
        )
        .with_request_id(request_id.to_string())),
    }
}

pub(crate) fn request_id_from_headers(headers: &HeaderMap) -> Option<String> {
    header_string(headers, "X-Request-Id").or_else(|| header_string(headers, "X-Request-ID"))
}

fn user_id_from_headers(headers: &HeaderMap) -> Option<String> {
    header_string(headers, "X-User-Id").or_else(|| header_string(headers, "X-User-ID"))
}

fn groups_from_headers(headers: &HeaderMap) -> Vec<String> {
    header_string(headers, "X-Groups")
        .map(|raw| parse_group_list(&raw))
        .unwrap_or_default()
}

fn parse_group_list(raw: &str) -> Vec<String> {
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut groups = Vec::new();

    for group in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if seen.insert(group.to_string()) {
            groups.push(group.to_string());
        }
    }

    groups
}

fn extract_required_claim(
    obj: &serde_json::Map<String, Value>,
    claim: &str,
    request_id: &str,
) -> Result<String, ApiError> {
    obj.get(claim)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ApiError::invalid_token().with_request_id(request_id.to_string()))
}

fn extract_groups_claim(
    obj: &serde_json::Map<String, Value>,
    claim: &str,
    request_id: &str,
) -> Result<Vec<String>, ApiError> {
    let Some(value) = obj.get(claim) else {
        return Ok(Vec::new());
    };

    match value {
        Value::Null => Ok(Vec::new()),
        Value::String(raw) => Ok(parse_group_list(raw)),
        Value::Array(values) => {
            let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
            let mut groups = Vec::new();

            for value in values {
                let Some(value) = value.as_str() else {
                    return Err(ApiError::invalid_token().with_request_id(request_id.to_string()));
                };
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if seen.insert(trimmed.to_string()) {
                    groups.push(trimmed.to_string());
                }
            }

            Ok(groups)
        }
        _ => Err(ApiError::invalid_token().with_request_id(request_id.to_string())),
    }
}

fn require_issuer_claim(
    obj: &serde_json::Map<String, Value>,
    request_id: &str,
) -> Result<(), ApiError> {
    let issuer = obj
        .get("iss")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    if issuer.is_none() {
        return Err(ApiError::invalid_token().with_request_id(request_id.to_string()));
    }
    Ok(())
}

fn require_audience_claim(
    obj: &serde_json::Map<String, Value>,
    request_id: &str,
) -> Result<(), ApiError> {
    let has_audience = match obj.get("aud") {
        Some(Value::String(value)) => !value.is_empty(),
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .any(|value| !value.is_empty()),
        _ => false,
    };
    if !has_audience {
        return Err(ApiError::invalid_token().with_request_id(request_id.to_string()));
    }
    Ok(())
}

pub(crate) fn bearer_token(headers: &HeaderMap) -> Option<String> {
    let raw = header_string(headers, "Authorization")?;
    let token = raw.strip_prefix("Bearer ")?;
    Some(token.to_string())
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    let value = headers.get(name)?;
    header_value_to_string(value)
}

fn header_value_to_string(value: &HeaderValue) -> Option<String> {
    value.to_str().ok().map(str::to_string)
}

/// Authentication middleware.
///
/// This runs before other middleware (e.g. rate limiting) and injects a verified
/// [`RequestContext`] into request extensions.
pub async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let (mut parts, body) = req.into_parts();
    let resource = parts.uri.path().to_string();
    let request_id =
        request_id_from_headers(&parts.headers).unwrap_or_else(|| Ulid::new().to_string());

    let ctx = match RequestContext::from_request_parts(&mut parts, &state).await {
        Ok(ctx) => ctx,
        Err(err) => {
            let reason = if err.code() == "MISSING_AUTH" {
                crate::audit::REASON_MISSING_TOKEN
            } else {
                crate::audit::REASON_INVALID_TOKEN
            };
            let audit_request_id = err.request_id().unwrap_or(&request_id);
            crate::audit::emit_auth_deny(&state, audit_request_id, &resource, reason);
            return err.into_response();
        }
    };

    crate::audit::emit_auth_allow(&state, &ctx, &resource);

    let mut req = Request::from_parts(parts, body);
    let request_id = ctx.request_id.clone();
    req.extensions_mut().insert(ctx);

    let mut response = next.run(req).await;
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{Request as AxumRequest, StatusCode};

    use crate::config::{Config, Posture};
    use crate::server::AppState;

    #[tokio::test]
    async fn test_request_context_accepts_debug_headers_in_dev() {
        let config = Config {
            debug: true,
            posture: Posture::Dev,
            ..Config::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));

        let request = AxumRequest::builder()
            .uri("/")
            .header("X-Tenant-Id", "tenant-1")
            .header("X-Workspace-Id", "workspace-1")
            .header("X-User-Id", "user-1")
            .header("X-Groups", "analysts,admins,analysts")
            .body(Body::empty())
            .expect("request");
        let (mut parts, _body) = request.into_parts();

        let ctx = RequestContext::from_request_parts(&mut parts, &state)
            .await
            .expect("request context");
        assert_eq!(ctx.tenant, "tenant-1");
        assert_eq!(ctx.workspace, "workspace-1");
        assert_eq!(ctx.user_id.as_deref(), Some("user-1"));
        assert_eq!(
            ctx.groups,
            vec!["analysts".to_string(), "admins".to_string()]
        );
    }

    #[tokio::test]
    async fn test_request_context_requires_jwt_outside_dev() {
        let config = Config {
            debug: true,
            posture: Posture::Private,
            ..Config::default()
        };
        let state = Arc::new(AppState::with_memory_storage(config));

        let request = AxumRequest::builder()
            .uri("/")
            .header("X-Tenant-Id", "tenant-1")
            .header("X-Workspace-Id", "workspace-1")
            .body(Body::empty())
            .expect("request");
        let (mut parts, _body) = request.into_parts();

        let err = RequestContext::from_request_parts(&mut parts, &state)
            .await
            .unwrap_err();
        assert_eq!(err.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(err.message(), "Authorization header required");
    }
}
