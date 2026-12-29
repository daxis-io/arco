//! Temporary credential routes for the Unity Catalog facade.
//!

mod s3_read;

use std::sync::Arc;

use arco_catalog::StateToken;
use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::credential_vending::{
    CredentialDecision, CredentialOperation, CredentialVendingAuthorization,
    CredentialVendingDecision, CredentialVendingEngine, CredentialVendingRequest,
    DEFAULT_CREDENTIAL_TTL,
};
use arco_catalog::error::CatalogError;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::publish::ObservedStorageGovernance;
use arco_catalog::storage_governance::PathAuthorityKind;
use axum::Json;
use axum::Router;
use axum::extract::{Extension, OriginalUri, State};
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::json;

use crate::audit;
use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogErrorResponse, UnityCatalogResult};
use crate::routes::common::{
    authz_context_denial_reason_for_watermark, authz_denial_reason_for_watermark,
    map_catalog_error, resolve_compiled_permissions, scoped_storage,
};
use crate::state::UnityCatalogState;

#[derive(Debug, Clone, Default, Deserialize, utoipa::ToSchema)]
#[schema(title = "GenerateTemporaryTableCredentialRequestBody")]
#[serde(default)]
pub(crate) struct GenerateTemporaryTableCredentialRequestBody {
    table_id: Option<String>,
    operation: Option<String>,
    requested_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, utoipa::ToSchema)]
#[schema(title = "GenerateTemporaryPathCredentialRequestBody")]
pub(crate) struct GenerateTemporaryPathCredentialRequestBody {
    /// Cloud storage URL (e.g. `gs://bucket/path`).
    url: String,
    /// Requested operation.
    operation: String,
    /// Requested TTL in seconds.
    requested_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
pub(crate) struct CredentialAuthzTarget {
    pub(crate) object_id: String,
    pub(crate) object_type: &'static str,
    pub(crate) privilege: Privilege,
}

/// Fresh table authorization evidence shared by bounded data-read consumers.
#[derive(Debug, Clone)]
pub(crate) struct TableAuthorization {
    pub(crate) target: CredentialAuthzTarget,
    pub(crate) observed: ObservedStorageGovernance,
}

/// A workspace's permission and storage governance inputs for one admission.
pub(super) struct TableAccessSnapshot {
    permissions: Option<Arc<CompiledPermissionSet>>,
    observed: ObservedStorageGovernance,
}

/// Governed-path authorization evidence shared by credential and table-read routes.
#[derive(Debug, Clone)]
pub(crate) struct AuthorizedCredentialPath {
    pub(crate) observed: ObservedStorageGovernance,
    pub(crate) decision: CredentialVendingDecision,
    tenant_identity_cut: Option<StateToken>,
}

impl AuthorizedCredentialPath {
    pub(crate) async fn revalidate(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
    ) -> UnityCatalogResult<()> {
        revalidate_disclosure_authority(
            state,
            ctx,
            &self.observed,
            self.tenant_identity_cut.as_ref(),
        )
        .await
    }
}

/// Temporary credential route group.
pub fn routes() -> Router<UnityCatalogState> {
    Router::new()
        .route(
            "/temporary-model-version-credentials",
            post(post_temporary_model_version_credentials),
        )
        .route(
            "/temporary-table-credentials",
            post(post_temporary_table_credentials),
        )
        .route(
            "/temporary-volume-credentials",
            post(post_temporary_volume_credentials),
        )
        .route(
            "/temporary-path-credentials",
            post(post_temporary_path_credentials),
        )
}

/// `POST /temporary-model-version-credentials` (known UC operation; currently unsupported).
#[utoipa::path(
    post,
    path = "/temporary-model-version-credentials",
    tag = "TemporaryCredentials",
    responses(
        (status = 501, description = "Operation not supported", body = UnityCatalogErrorResponse),
    )
)]
pub async fn post_temporary_model_version_credentials(
    method: Method,
    uri: Uri,
    original_uri: OriginalUri,
) -> UnityCatalogError {
    super::common::known_but_unsupported(&method, &uri, &original_uri)
}

/// Generates temporary table credential decisions.
///
/// # Errors
///
/// Returns a UC error response when the table, authorization, storage-governance
/// projection, or requested operation is invalid for credential vending.
#[utoipa::path(
    post,
    path = "/temporary-table-credentials",
    tag = "TemporaryCredentials",
    request_body = GenerateTemporaryTableCredentialRequestBody,
    responses(
        (status = 200, description = "AWS credentials for an opted-in external table READ, or the standard credential decision.", body = s3_read::TemporaryCredentials),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Credential request denied.", body = UnityCatalogErrorResponse),
        (status = 404, description = "Table not found.", body = UnityCatalogErrorResponse),
        (status = 503, description = "Credential scope unavailable.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn post_temporary_table_credentials(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    payload: Json<GenerateTemporaryTableCredentialRequestBody>,
) -> UnityCatalogResult<Response> {
    let Json(payload) = payload;
    let table_id = payload
        .table_id
        .ok_or_else(|| UnityCatalogError::BadRequest {
            message: "missing table_id".to_string(),
        })?;
    let operation = payload
        .operation
        .ok_or_else(|| UnityCatalogError::BadRequest {
            message: "missing operation".to_string(),
        })?;
    let table_read = operation.eq_ignore_ascii_case("READ");
    let Some(operation) = CredentialOperation::from_uc_operation(&operation) else {
        return Err(UnityCatalogError::BadRequest {
            message: format!("unknown table operation: {operation}"),
        });
    };
    let vending = state.s3_table_read.as_ref().filter(|vending| {
        table_read
            && vending.binding.tenant == ctx.tenant
            && vending.binding.workspace == ctx.workspace
            && uuid::Uuid::parse_str(&table_id).ok() == Some(vending.binding.table_id)
    });
    // Only the opted-in request uses UUID identity. Legacy decision requests retain
    // their original identifier lookup and error behavior.
    let table_id = vending.map_or(table_id, |vending| vending.binding.table_id.to_string());
    let table_authorization = authorize_table_access(
        &state,
        &ctx,
        &table_id,
        table_privilege_for_operation(operation),
    )
    .await?;

    let requested_ttl = payload
        .requested_ttl_seconds
        .map_or(DEFAULT_CREDENTIAL_TTL, std::time::Duration::from_secs);
    if let Some(vending) = vending {
        return s3_read::vend(&state, &ctx, table_authorization, vending, requested_ttl).await;
    }

    let table = crate::routes::common::catalog_authority_for_read(&state, &ctx)
        .await?
        .get_table_by_id(&table_id)
        .await
        .map_err(map_catalog_error)?
        .ok_or_else(|| UnityCatalogError::NotFound {
            message: format!("table not found: {table_id}"),
        })?;
    if table
        .format
        .as_deref()
        .is_some_and(|format| format.eq_ignore_ascii_case("delta"))
    {
        let catalog = scoped_storage(&state, &ctx)?;
        arco_catalog::managed_delta::resolve_analytical_storage(
            state.managed_delta_storage.as_ref(),
            &catalog,
            &table,
        )
        .await
        .map_err(map_catalog_error)?;
    }
    let location = table
        .location
        .ok_or_else(|| UnityCatalogError::BadRequest {
            message: format!("table has no storage location: {table_id}"),
        })?;

    vend_path_credentials(
        &state,
        &ctx,
        location,
        operation,
        Some(table_authorization.target),
        Some(table_authorization.observed),
        requested_ttl,
    )
    .await
    .map(IntoResponse::into_response)
}

/// `POST /temporary-volume-credentials` (known UC operation; currently unsupported).
#[utoipa::path(
    post,
    path = "/temporary-volume-credentials",
    tag = "TemporaryCredentials",
    responses(
        (status = 501, description = "Operation not supported", body = UnityCatalogErrorResponse),
    )
)]
pub async fn post_temporary_volume_credentials(
    method: Method,
    uri: Uri,
    original_uri: OriginalUri,
) -> UnityCatalogError {
    super::common::known_but_unsupported(&method, &uri, &original_uri)
}

/// Generates temporary path credentials.
///
/// # Errors
///
/// Returns a UC error response when the operation is unknown, authorization is
/// denied, or the published storage-governance projection is unavailable.
#[utoipa::path(
    post,
    path = "/temporary-path-credentials",
    tag = "TemporaryCredentials",
    request_body = GenerateTemporaryPathCredentialRequestBody,
    responses(
        (status = 200, description = "Successful response."),
        (status = 400, description = "Bad request.", body = UnityCatalogErrorResponse),
        (status = 403, description = "Credential request denied.", body = UnityCatalogErrorResponse),
        (status = 503, description = "Credential scope unavailable.", body = UnityCatalogErrorResponse),
    )
)]
pub(crate) async fn post_temporary_path_credentials(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Json(request): Json<GenerateTemporaryPathCredentialRequestBody>,
) -> UnityCatalogResult<(StatusCode, Json<serde_json::Value>)> {
    let Some(operation) = CredentialOperation::from_uc_operation(&request.operation) else {
        return Err(UnityCatalogError::BadRequest {
            message: format!("unknown path operation: {}", request.operation),
        });
    };
    let permissions = resolve_compiled_permissions(&state, &ctx).await;
    if let Some(reason_code) =
        authz_context_denial_reason_for_watermark(permissions.as_deref(), &ctx, None)
    {
        audit::emit_credentials_deny(&state, &ctx, &request.url, &reason_code);
        return credential_denied(&reason_code, None);
    }

    vend_path_credentials(
        &state,
        &ctx,
        request.url,
        operation,
        None,
        None,
        request
            .requested_ttl_seconds
            .map_or(DEFAULT_CREDENTIAL_TTL, std::time::Duration::from_secs),
    )
    .await
}

#[allow(clippy::too_many_lines)]
async fn vend_path_credentials(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    requested_path: String,
    operation: CredentialOperation,
    authz_target: Option<CredentialAuthzTarget>,
    observed_storage_governance: Option<ObservedStorageGovernance>,
    requested_ttl: std::time::Duration,
) -> UnityCatalogResult<(StatusCode, Json<serde_json::Value>)> {
    let table_read = operation == CredentialOperation::Read
        && authz_target
            .as_ref()
            .is_some_and(|target| target.object_type == "TABLE");
    let authorization = authorize_path_access(
        state,
        ctx,
        &requested_path,
        operation,
        authz_target,
        observed_storage_governance,
        requested_ttl,
    )
    .await?;

    if table_read
        && authorization.decision.provider.as_deref() == Some("r2")
        && state
            .s3_table_read
            .as_ref()
            .is_some_and(|vending| vending.binding.provider.is_r2())
    {
        let reason = "s3_table_read_binding_mismatch";
        audit::emit_credentials_deny(state, ctx, &requested_path, reason);
        return Err(credential_scope_denied(reason, None));
    }

    // Post-mint fence: freshness was an observation taken before the cache
    // identity check, the authorization checks, and the decision. Re-read the
    // latest committed watermark and refuse to hand out the credential if the
    // ledger moved underneath the decision, so a revocation committed inside
    // that window cannot be answered with an allow from pre-revocation state.
    authorization.revalidate(state, ctx).await?;

    audit::emit_credentials_decision(state, ctx, &requested_path, &authorization.decision);

    let decision = authorization.decision;

    let credentials = decision
        .authorized_path_prefixes
        .iter()
        .map(|prefix| {
            json!({
                "prefix": prefix,
                "provider": decision.provider.as_deref(),
                "credential_kind": decision.credential_kind.as_deref()
            })
        })
        .collect::<Vec<_>>();

    let payload = json!({
        "decision": decision.decision.as_str(),
        "reason_code": decision.reason_code,
        "authorized_path_prefixes": decision.authorized_path_prefixes,
        "provider": decision.provider,
        "credential_kind": decision.credential_kind,
        "max_ttl_seconds": decision.max_ttl.as_secs(),
        "audit_event_id": decision.audit_event_id,
        "credentials": credentials,
    });

    Ok((StatusCode::OK, Json(payload)))
}

/// Resolves current table permission and fresh storage-governance evidence.
///
/// This is shared with the table-read extension so that it uses the exact same
/// authoritative metastore replay and watermark discipline as credential
/// vending instead of creating a second authorization path.
pub(crate) async fn authorize_table_access(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    privilege: Privilege,
) -> UnityCatalogResult<TableAuthorization> {
    let snapshot = TableAccessSnapshot::load(state, ctx, table_id).await?;
    let target = snapshot.require_table_grant(state, ctx, table_id, privilege)?;
    Ok(TableAuthorization {
        target,
        observed: snapshot.observed,
    })
}

impl TableAccessSnapshot {
    pub(super) async fn load(
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        table_id: &str,
    ) -> UnityCatalogResult<Self> {
        let permissions = resolve_compiled_permissions(state, ctx).await;
        if let Some(reason_code) =
            authz_context_denial_reason_for_watermark(permissions.as_deref(), ctx, None)
        {
            audit::emit_credentials_deny(state, ctx, table_id, &reason_code);
            return Err(credential_scope_denied(&reason_code, None));
        }
        let storage = scoped_storage(state, ctx)?;
        let observed = state
            .storage_governance_cache
            .load_observed(&storage)
            .await
            .map_err(|err| credential_projection_error(&err))?;
        Ok(Self {
            permissions,
            observed,
        })
    }

    pub(super) fn require_table_grant(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        table_id: &str,
        privilege: Privilege,
    ) -> UnityCatalogResult<CredentialAuthzTarget> {
        let target = CredentialAuthzTarget {
            object_id: table_id.to_string(),
            object_type: "TABLE",
            privilege,
        };
        if let Some(reason_code) = credential_authz_denial_reason_for_watermark(
            self.permissions.as_deref(),
            ctx,
            &target,
            Some(&self.observed.published.ledger_watermark),
        ) {
            audit::emit_credentials_deny(state, ctx, table_id, &reason_code);
            return Err(credential_scope_denied(&reason_code, None));
        }
        Ok(target)
    }

    pub(super) async fn revalidate(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
    ) -> UnityCatalogResult<()> {
        revalidate_disclosure_authority(
            state,
            ctx,
            &self.observed,
            self.permissions
                .as_deref()
                .and_then(CompiledPermissionSet::tenant_identity_cut),
        )
        .await
    }

    pub(super) fn require_write_path(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        path: &str,
        target: CredentialAuthzTarget,
    ) -> UnityCatalogResult<()> {
        authorize_observed_path_access(
            state,
            ctx,
            path,
            CredentialOperation::Write,
            Some(target),
            &self.observed,
            DEFAULT_CREDENTIAL_TTL,
            self.permissions.as_deref(),
        )?;
        Ok(())
    }
}

/// Applies Arco's governed-path credential authorization without exposing a
/// provider credential. Callers must revalidate the returned observation
/// immediately before disclosure.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize_path_access(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    requested_path: &str,
    operation: CredentialOperation,
    authz_target: Option<CredentialAuthzTarget>,
    observed_storage_governance: Option<ObservedStorageGovernance>,
    requested_ttl: std::time::Duration,
) -> UnityCatalogResult<AuthorizedCredentialPath> {
    let permissions = resolve_compiled_permissions(state, ctx).await;
    if let Some(reason_code) =
        authz_context_denial_reason_for_watermark(permissions.as_deref(), ctx, None)
    {
        audit::emit_credentials_deny(state, ctx, requested_path, &reason_code);
        return Err(credential_scope_denied(&reason_code, None));
    }
    if !supports_vended_operation(operation) {
        audit::emit_credentials_deny(state, ctx, requested_path, "unsupported_operation");
        return Err(credential_scope_denied("unsupported_operation", None));
    }

    let observed = if let Some(observed) = observed_storage_governance {
        observed
    } else {
        let storage = scoped_storage(state, ctx)?;
        state
            .storage_governance_cache
            .load_observed(&storage)
            .await
            .map_err(|err| credential_projection_error(&err))?
    };
    let decision = authorize_observed_path_access(
        state,
        ctx,
        requested_path,
        operation,
        authz_target,
        &observed,
        requested_ttl,
        permissions.as_deref(),
    )?;
    let tenant_identity_cut = permissions
        .as_deref()
        .and_then(CompiledPermissionSet::tenant_identity_cut)
        .cloned();
    Ok(AuthorizedCredentialPath {
        observed,
        decision,
        tenant_identity_cut,
    })
}

#[allow(clippy::too_many_arguments)]
fn authorize_observed_path_access(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    requested_path: &str,
    operation: CredentialOperation,
    authz_target: Option<CredentialAuthzTarget>,
    observed: &ObservedStorageGovernance,
    requested_ttl: std::time::Duration,
    permissions: Option<&CompiledPermissionSet>,
) -> UnityCatalogResult<CredentialVendingDecision> {
    let published = &observed.published;
    let catalog_snapshot_version = published.ledger_watermark.clone();
    if let Some(reason_code) =
        authz_context_denial_reason_for_watermark(permissions, ctx, Some(&catalog_snapshot_version))
    {
        audit::emit_credentials_deny(state, ctx, requested_path, &reason_code);
        return Err(credential_scope_denied(&reason_code, None));
    }
    let storage_governance = &published.state;

    let Ok(path_decision) = storage_governance.authority_for_path(&ctx.workspace, requested_path)
    else {
        audit::emit_credentials_deny(state, ctx, requested_path, "path_not_governed");
        return Err(credential_scope_denied("access_denied", None));
    };

    let path_authority_object_type = match path_decision.authority_kind {
        PathAuthorityKind::ExternalLocation => "EXTERNAL_LOCATION",
        PathAuthorityKind::ManagedRoot => "MANAGED_ROOT",
    };
    let authz_target = authz_target.unwrap_or_else(|| CredentialAuthzTarget {
        object_id: path_decision.object_id.clone(),
        object_type: path_authority_object_type,
        privilege: path_privilege_for_operation(operation),
    });
    if let Some(reason_code) = credential_authz_denial_reason_for_watermark(
        permissions,
        ctx,
        &authz_target,
        Some(&catalog_snapshot_version),
    ) {
        audit::emit_credentials_deny(state, ctx, requested_path, &reason_code);
        return Err(credential_scope_denied("access_denied", None));
    }
    let permission_ledger_watermark = catalog_snapshot_version.clone();

    let decision = CredentialVendingEngine::default()
        .decide_path(
            storage_governance,
            &CredentialVendingRequest {
                principal_id: ctx.user_id.clone().unwrap_or_default(),
                groups_snapshot_version: "unknown".to_string(),
                workspace_id: ctx.workspace.clone(),
                request_id: ctx.request_id.clone(),
                operation,
                requested_path: requested_path.to_string(),
                requested_ttl,
                client_kind: "uc".to_string(),
                catalog_snapshot_version,
                freshness_observed_at: observed.observed_at,
                authorization: Some(CredentialVendingAuthorization {
                    principal_id: ctx.user_id.clone().unwrap_or_default(),
                    object_id: authz_target.object_id,
                    object_type: authz_target.object_type.to_string(),
                    privilege: authz_target.privilege,
                    permission_ledger_watermark,
                    path_authority_object_id: path_decision.object_id,
                    path_authority_object_type: path_authority_object_type.to_string(),
                }),
            },
        )
        .map_err(map_catalog_error)?;

    if decision.decision == CredentialDecision::Deny {
        audit::emit_credentials_decision(state, ctx, requested_path, &decision);
        return Err(credential_scope_denied(
            &decision.reason_code,
            Some(&decision.audit_event_id),
        ));
    }

    Ok(decision)
}

/// Revalidates the authority observed when the path was authorized.
///
/// Tenant-identity views must still name both cuts when the data or credential
/// is about to be returned. Workspace-only views retain the metastore check.
pub(crate) async fn revalidate_disclosure_authority(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    observed: &ObservedStorageGovernance,
    tenant_identity_cut: Option<&StateToken>,
) -> UnityCatalogResult<()> {
    let storage = scoped_storage(state, ctx)?;
    let latest = MetastoreLedger::new(storage)
        .map_err(map_catalog_error)?
        .latest_watermark()
        .await
        .map_err(|err| credential_projection_error(&err))?;
    if latest != observed.observed_watermark {
        tracing::warn!(
            request_id = %ctx.request_id,
            "metastore ledger advanced during disclosure; denying closed"
        );
        return Err(UnityCatalogError::ServiceUnavailable {
            message: "credential_scope_unavailable".to_string(),
        });
    }
    let Some(expected_cut) = tenant_identity_cut else {
        return Ok(());
    };
    let permissions = resolve_compiled_permissions(state, ctx).await;
    if authz_context_denial_reason_for_watermark(
        permissions.as_deref(),
        ctx,
        Some(&observed.published.ledger_watermark),
    )
    .is_some()
        || permissions
            .as_deref()
            .and_then(CompiledPermissionSet::tenant_identity_cut)
            != Some(expected_cut)
    {
        return Err(credential_scope_denied("authz_stale_identity_cut", None));
    }
    Ok(())
}

/// Maps a projection-load failure onto a stable public reason code.
///
/// The underlying [`CatalogError`] names internal state (ledger event IDs,
/// projection manifest paths, object versions, raw storage errors); it is
/// correlated in logs instead of being returned to the caller.
fn credential_projection_error(err: &CatalogError) -> UnityCatalogError {
    tracing::warn!(
        internal_error = %err,
        "redacted storage-governance projection error for credential vending"
    );
    UnityCatalogError::ServiceUnavailable {
        message: "credential_scope_unavailable".to_string(),
    }
}

fn credential_authz_denial_reason_for_watermark(
    permissions: Option<&CompiledPermissionSet>,
    ctx: &UnityCatalogRequestContext,
    target: &CredentialAuthzTarget,
    expected_ledger_watermark: Option<&str>,
) -> Option<String> {
    authz_denial_reason_for_watermark(
        permissions,
        ctx,
        &target.object_id,
        target.object_type,
        target.privilege,
        expected_ledger_watermark,
    )
}

fn supports_vended_operation(operation: CredentialOperation) -> bool {
    matches!(
        operation,
        CredentialOperation::Read | CredentialOperation::Write | CredentialOperation::List
    )
}

fn credential_denied(
    reason_code: &str,
    audit_event_id: Option<&str>,
) -> UnityCatalogResult<(StatusCode, Json<serde_json::Value>)> {
    Err(credential_scope_denied(reason_code, audit_event_id))
}

pub(crate) fn credential_scope_denied(
    reason_code: &str,
    audit_event_id: Option<&str>,
) -> UnityCatalogError {
    let suffix = audit_event_id.map_or_else(String::new, |id| format!(" audit_event_id={id}"));
    UnityCatalogError::Forbidden {
        message: format!("credential_scope_denied:{reason_code}{suffix}"),
    }
}

fn table_privilege_for_operation(operation: CredentialOperation) -> Privilege {
    match operation {
        CredentialOperation::Read | CredentialOperation::List => Privilege::Select,
        CredentialOperation::Write => Privilege::Modify,
        CredentialOperation::Manage | CredentialOperation::Delete => Privilege::Manage,
    }
}

fn path_privilege_for_operation(operation: CredentialOperation) -> Privilege {
    match operation {
        CredentialOperation::Read | CredentialOperation::List => Privilege::ReadFiles,
        CredentialOperation::Write => Privilege::WriteFiles,
        CredentialOperation::Manage | CredentialOperation::Delete => Privilege::Manage,
    }
}
