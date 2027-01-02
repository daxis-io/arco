//! Shared UC route helpers.

use std::sync::Arc;

use arco_catalog::CompletedChanges;
use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::authz::decision::{AuthzDecision, AuthzRequest};
use arco_catalog::authz::object_access::{CallerView, ObjectPath};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::publish::publish_storage_governance_projection as publish_governance;
use arco_catalog::metastore::replay::MetastoreState;
use arco_catalog::write_options::WriteOptions;
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityKind, CatalogError, StateScope, Tier1Compactor,
};
use arco_core::{CatalogPaths, ControlPlaneScope, ScopedStorage};
use serde::{Deserialize, Deserializer};

use crate::context::UnityCatalogRequestContext;
use axum::Json;
use axum::extract::OriginalUri;
use axum::http::{Method, Uri};
use axum::response::{IntoResponse, Response};

use crate::error::UnityCatalogError;
use crate::state::UnityCatalogState;

const PUBLIC_STORAGE_UNAVAILABLE_MESSAGE: &str = "Service temporarily unavailable";
const PUBLIC_INTERNAL_ERROR_MESSAGE: &str = "Internal server error";

/// Returns a standardized UC `501` for known-but-unsupported operations.
pub(crate) fn known_but_unsupported(
    method: &Method,
    uri: &Uri,
    original_uri: &OriginalUri,
) -> UnityCatalogError {
    let display_path = original_uri.0.path();
    if let Some(message) =
        crate::support::unsupported_message_for_display(method, uri.path(), display_path)
    {
        return UnityCatalogError::NotImplemented { message };
    }
    UnityCatalogError::NotImplemented {
        message: format!("operation not supported: {method} {display_path}"),
    }
}

fn unity_catalog_error_for_status(http_status: u16, message: String) -> UnityCatalogError {
    match http_status {
        400 => UnityCatalogError::BadRequest { message },
        413 => UnityCatalogError::PayloadTooLarge { message },
        401 => UnityCatalogError::Unauthorized { message },
        403 => UnityCatalogError::Forbidden { message },
        404 => UnityCatalogError::NotFound { message },
        409 | 412 => UnityCatalogError::Conflict { message },
        429 => UnityCatalogError::TooManyRequests { message },
        501 => UnityCatalogError::NotImplemented { message },
        503 => UnityCatalogError::ServiceUnavailable { message },
        _ => UnityCatalogError::Internal { message },
    }
}

/// The retryable busy refusal shared by lock contention and an exhausted
/// conflict retry budget: nothing was applied and repeating the request can succeed.
fn write_busy(message: &str, retry_after_seconds: u64) -> UnityCatalogError {
    UnityCatalogError::CatalogAuthorityUnavailable {
        error_code: "CATALOG_WRITE_BUSY",
        message: message.to_string(),
        retry_after_seconds,
    }
}

#[allow(clippy::cognitive_complexity)]
pub(crate) fn map_catalog_error(err: CatalogError) -> UnityCatalogError {
    match err {
        CatalogError::Validation { message } => UnityCatalogError::BadRequest { message },
        CatalogError::AlreadyExists { entity, name } => UnityCatalogError::Conflict {
            message: format!("already exists: {entity} {name}"),
        },
        CatalogError::NotFound { entity, name } => UnityCatalogError::NotFound {
            message: format!("not found: {entity} {name}"),
        },
        CatalogError::PreconditionFailed { message } | CatalogError::CasFailed { message } => {
            UnityCatalogError::Conflict { message }
        }
        CatalogError::StaleWriterEpoch { message } => {
            tracing::warn!(internal_error = %message, "UC catalog authority fencing failure");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_FENCED",
                message: "Catalog authority fencing check failed".to_string(),
                retry_after_seconds: 1,
            }
        }
        CatalogError::AmbiguousAuthorityOutcome { message } => {
            tracing::warn!(internal_error = %message, "ambiguous UC catalog authority outcome");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_UNKNOWN_OUTCOME",
                message: "Catalog mutation outcome is not yet known".to_string(),
                retry_after_seconds: 1,
            }
        }
        CatalogError::MaintenanceBackpressure { message } => {
            tracing::warn!(internal_error = %message, "UC catalog authority maintenance backpressure");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE",
                message: "Catalog authority maintenance is catching up".to_string(),
                retry_after_seconds: 5,
            }
        }
        CatalogError::LockContended { message } => {
            tracing::warn!(internal_error = %message, "UC catalog write lock busy");
            write_busy("Another catalog write holds the lock; retry shortly", 5)
        }
        CatalogError::ConflictBudgetExhausted { message } => {
            tracing::warn!(internal_error = %message, "UC catalog conflict retry budget exhausted");
            write_busy(
                "Concurrent catalog writes kept this request from committing; retry shortly",
                1,
            )
        }
        CatalogError::UnsupportedAuthorityFormat { message } => {
            tracing::warn!(internal_error = %message, "unsupported UC catalog authority format");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_UNSUPPORTED_FORMAT",
                message: "Catalog authority format is not supported by this server".to_string(),
                retry_after_seconds: 5,
            }
        }
        CatalogError::FormatMarkerUnreadable { path } => {
            tracing::warn!(path = %path, "format-capability marker is unreadable");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "FORMAT_MARKER_UNREADABLE",
                message: format!(
                    "this server needs read access to the scope's format-capability marker at {path} (relative to the workspace root)"
                ),
                retry_after_seconds: 5,
            }
        }
        CatalogError::RequestFailed {
            http_status,
            message,
        } => unity_catalog_error_for_status(http_status, message),
        CatalogError::UnsupportedOperation { message } => UnityCatalogError::NotImplemented {
            message: format!("unsupported operation: {message}"),
        },
        CatalogError::Storage { message } => {
            tracing::warn!(internal_error = %message, "redacted UC storage error");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_UNAVAILABLE",
                message: PUBLIC_STORAGE_UNAVAILABLE_MESSAGE.to_string(),
                retry_after_seconds: 1,
            }
        }
        CatalogError::Serialization { message }
        | CatalogError::Parquet { message }
        | CatalogError::InvariantViolation { message } => {
            tracing::warn!(internal_error = %message, "redacted UC internal error");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_CORRUPT",
                message: "Catalog authority state failed integrity validation".to_string(),
                retry_after_seconds: 5,
            }
        }
        error => {
            tracing::warn!(internal_error = %error, "redacted unknown UC catalog authority error");
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code: "CATALOG_AUTHORITY_UNAVAILABLE",
                message: PUBLIC_INTERNAL_ERROR_MESSAGE.to_string(),
                retry_after_seconds: 1,
            }
        }
    }
}

/// Write options for a UC mutation.
///
/// They carry the request's verified principal as the catalog caller
/// (ADR-045 phase P2): the write records it as actor and, after the scope's
/// format-capability marker, as the owner of a create, and binds the
/// receipt. They change no allow or deny decision.
pub(crate) fn writer_options(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> WriteOptions {
    let mut options = WriteOptions::default()
        .with_actor(format!("uc:{}", ctx.tenant))
        .with_request_id(&ctx.request_id);
    if let Some(caller) = arco_catalog::authz::ownership::workspace_request_caller(
        &ctx.tenant,
        &ctx.workspace,
        ctx.user_id.as_deref(),
        &ctx.request_id,
    ) {
        options = options.with_caller(caller);
    }
    if let Some(sink) = state.decision_sink.clone() {
        options = options.with_decision_sink(sink);
    }

    if let Some(key) = ctx.idempotency_key.as_ref() {
        options.with_idempotency_key(key)
    } else {
        options
    }
}

pub(crate) fn reject_table_commit_for_control_v1(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<(), UnityCatalogError> {
    if state
        .catalog_authority_bindings
        .resolve(&ctx.tenant, &ctx.workspace)
        == CatalogAuthorityKind::ControlV1
    {
        return Err(UnityCatalogError::CatalogAuthorityUnavailable {
            error_code: "CATALOG_AUTHORITY_TABLE_COMMIT_DISABLED",
            message: "Table-format commits are not enabled for the control/v1 catalog-DDL pilot"
                .to_string(),
            retry_after_seconds: 5,
        });
    }
    Ok(())
}

pub(crate) fn uses_control_v1_catalog_authority(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> bool {
    state
        .catalog_authority_bindings
        .resolve(&ctx.tenant, &ctx.workspace)
        == CatalogAuthorityKind::ControlV1
}

#[allow(clippy::option_option)]
pub(crate) fn deserialize_nullable_patch_field<'de, D, T>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

pub(crate) fn scoped_storage(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<ScopedStorage, UnityCatalogError> {
    ctx.scoped_storage(state.storage.clone())
}

pub(crate) async fn governance_mutation_view(
    ledger: &MetastoreLedger,
) -> Result<(MetastoreState, u64), UnityCatalogError> {
    ledger
        .governance_mutation_view()
        .await
        .map_err(map_catalog_error)
}

/// Publishes the metastore projection at the current ledger watermark.
///
/// This is the production storage-governance projection publisher (#362):
/// every successful metastore ledger commit made by a UC governance route must
/// be followed by this call so that credential vending serves from a fresh
/// published projection instead of denying closed forever. The call is
/// idempotent and monotonic, so route handlers also invoke it *before*
/// validating a new mutation: any earlier commit whose publication failed is
/// healed by the next authorized governance request.
pub(crate) async fn publish_storage_governance_projection(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<(), UnityCatalogError> {
    let storage = scoped_storage(state, ctx)?;
    publish_governance(&storage)
        .await
        .map_err(map_catalog_error)
}

pub(crate) fn control_plane_scope(
    ctx: &UnityCatalogRequestContext,
) -> Result<ControlPlaneScope, UnityCatalogError> {
    ControlPlaneScope::workspace_alias(ctx.tenant.as_str(), ctx.workspace.as_str()).map_err(|err| {
        UnityCatalogError::BadRequest {
            message: err.to_string(),
        }
    })
}

/// Resolves the compiled permission view for this request scope.
///
/// Production wiring supplies a [`crate::permissions::CompiledPermissionSource`],
/// which compiles a scope-correct view from the scope's authoritative metastore
/// ledger; harnesses may instead pin a static view. Resolution failures return
/// `None` and every caller treats that as a denial, so an unreachable or
/// unreadable permission source is fail-closed, never fail-open.
pub(crate) async fn resolve_compiled_permissions(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Option<Arc<CompiledPermissionSet>> {
    if let Some(source) = state.permission_source.as_ref() {
        return crate::permissions::resolve_admitted_permissions(
            source.as_ref(),
            "uc",
            ctx.tenant.as_str(),
            ctx.workspace.as_str(),
            ctx.request_id.as_str(),
        )
        .await;
    }
    let compiled = state.compiled_permissions.as_ref()?;
    let guard = compiled.read().ok()?;
    guard
        .tenant_identity_cut()
        .is_none()
        .then(|| Arc::clone(&guard))
}

pub(crate) fn authz_context_denial_reason_for_watermark(
    permissions: Option<&CompiledPermissionSet>,
    ctx: &UnityCatalogRequestContext,
    expected_ledger_watermark: Option<&str>,
) -> Option<String> {
    let Some(principal_id) = ctx.user_id.as_ref() else {
        return Some("unauthenticated_principal".to_string());
    };
    let Some(compiled_permissions) = permissions else {
        return Some("permissions_unavailable".to_string());
    };
    if !compiled_permissions.fresh {
        return Some("authz_stale_projection".to_string());
    }
    if let Some(expected_ledger_watermark) = expected_ledger_watermark
        && compiled_permissions.ledger_watermark != expected_ledger_watermark
    {
        return Some("authz_stale_projection".to_string());
    }
    if principal_id.is_empty() {
        return Some("unauthenticated_principal".to_string());
    }

    None
}

pub(crate) fn authz_denial_reason_for_watermark(
    permissions: Option<&CompiledPermissionSet>,
    ctx: &UnityCatalogRequestContext,
    object_id: &str,
    object_type: &str,
    privilege: Privilege,
    expected_ledger_watermark: Option<&str>,
) -> Option<String> {
    if let Some(reason_code) =
        authz_context_denial_reason_for_watermark(permissions, ctx, expected_ledger_watermark)
    {
        return Some(reason_code);
    }
    let Some(compiled_permissions) = permissions else {
        return Some("permissions_unavailable".to_string());
    };
    let Some(principal_id) = ctx.user_id.as_ref() else {
        return Some("unauthenticated_principal".to_string());
    };
    let request = AuthzRequest::new(
        principal_id.clone(),
        object_id.to_string(),
        object_type.to_string(),
        privilege,
    )
    .with_request_id(&ctx.request_id);
    AuthzDecision::denial_reason(&request, compiled_permissions)
        .map(|reason| format!("authz_{reason}"))
}

/// Authorizes a privilege on a securable, resolving the request scope's
/// compiled permission view first.
pub(crate) async fn require_authz(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    object_id: &str,
    object_type: &str,
    privilege: Privilege,
    message_prefix: &str,
) -> Result<(), UnityCatalogError> {
    let permissions = resolve_compiled_permissions(state, ctx).await;
    if let Some(reason_code) = authz_denial_reason_for_watermark(
        permissions.as_deref(),
        ctx,
        object_id,
        object_type,
        privilege,
        None,
    ) {
        return Err(UnityCatalogError::Forbidden {
            message: format!("{message_prefix}:{reason_code}"),
        });
    }
    Ok(())
}

/// Refuses a request without a principal as [`require_catalog_access`] does, for
/// a route that reads an object before it knows what to require.
pub(crate) fn require_principal(
    ctx: &UnityCatalogRequestContext,
    message_prefix: &str,
) -> Result<(), UnityCatalogError> {
    if ctx.user_id.as_deref().is_none_or(str::is_empty) {
        return Err(UnityCatalogError::Forbidden {
            message: format!("{message_prefix}:unauthenticated_principal"),
        });
    }
    Ok(())
}

/// Resolves the catalog, and the schema in it, that a change is authorized on.
///
/// The caller decides on the stable IDs in the path and passes the same path to
/// the change, with [`WriteOptions::with_expected_path`]. Without a principal
/// nothing is read. In a workspace without a catalog nothing resolves.
pub(crate) async fn resolve_path(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    catalog: &str,
    schema: Option<&str>,
    message_prefix: &str,
) -> Result<ObjectPath, UnityCatalogError> {
    require_principal(ctx, message_prefix)?;
    let Some(reader) = authoritative_catalog_reader(state, ctx).await? else {
        return Ok(ObjectPath::unresolved(catalog, schema));
    };
    reader
        .resolve_path(catalog, schema)
        .await
        .map_err(map_catalog_error)
}

/// Authorizes a catalog, schema or table DDL operation against the request
/// scope's compiled permission view.
///
/// Every requirement of `access` must be met (see [`crate::catalog_access`]).
/// A missing principal, an unavailable or stale view, or any unmet requirement
/// returns `403` before the caller touches catalog state.
pub(crate) async fn require_catalog_access(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    access: &crate::catalog_access::CatalogAccess,
    message_prefix: &str,
) -> Result<(), UnityCatalogError> {
    let permissions = resolve_compiled_permissions(state, ctx).await;
    let denied = |reason: String| UnityCatalogError::Forbidden {
        message: format!("{message_prefix}:{reason}"),
    };
    if let Some(reason) =
        authz_context_denial_reason_for_watermark(permissions.as_deref(), ctx, None)
    {
        return Err(denied(reason));
    }
    let (Some(permissions), Some(principal_id)) = (permissions, ctx.user_id.as_deref()) else {
        return Err(denied("permissions_unavailable".to_string()));
    };
    let scope = control_plane_scope(ctx)?;
    access
        .evaluate(
            &permissions,
            principal_id,
            scope.metastore_id(),
            &ctx.request_id,
        )
        .map_err(|denial| {
            // Which table requirement is unmet depends on name resolution.
            if matches!(
                message_prefix,
                "delete_table_denied" | "delta_preview_denied"
            ) {
                denied(denial.mutation_reason().to_owned())
            } else {
                denied(denial.reason())
            }
        })
}

/// What the caller finished earlier with the key of this request, if the scope
/// keeps receipts that name their caller.
///
/// A retry asks this before anything else. The names in it may lead to nothing
/// now, or to another object, so they cannot authorize it.
pub(crate) async fn completed_changes(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<Option<CompletedChanges>, UnityCatalogError> {
    if ctx.idempotency_key.is_none()
        || ctx.user_id.as_deref().is_none_or(str::is_empty)
        || !uses_control_v1_catalog_authority(state, ctx)
    {
        return Ok(None);
    }
    Ok(catalog_authority(state, ctx)
        .await?
        .into_completed_changes())
}

/// Lets a metastore administrator retry with a receipt that does not name its
/// principal or its object. Everyone else is refused it (ADR-045 section 7.5).
pub(crate) async fn with_receipt_access(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    options: WriteOptions,
) -> WriteOptions {
    if ctx.idempotency_key.is_none() || !uses_control_v1_catalog_authority(state, ctx) {
        return options;
    }
    match DetailView::resolve(state, ctx, true).await {
        Ok(view) if view.0.as_ref().is_some_and(CallerView::is_administrator) => {
            options.with_unattributed_receipts()
        }
        _ => options,
    }
}

/// The view that decides what the answer to a finished change may show. `None`
/// for a caller without any right, or when the view is unavailable or stale: the
/// request is then refused like a new one.
pub(crate) async fn completed_change_view(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<Option<DetailView>, UnityCatalogError> {
    let view = DetailView::resolve(state, ctx, true).await?;
    Ok(Some(view).filter(|view| view.0.as_ref().is_some_and(CallerView::is_admitted)))
}

/// The answer to a finished change. Without current read access to the recorded
/// object it is the status only (ADR-045 section 7.3).
pub(crate) fn completed_response<T: serde::Serialize>(content: Option<T>) -> Response {
    content.map_or_else(
        || Json(serde_json::json!({"status": "committed", "replayed": true})).into_response(),
        |content| Json(content).into_response(),
    )
}

/// Which catalogs and schemas a read may show in full.
///
/// Properties and storage roots are shown only to a caller that may manage the
/// object. Everyone else gets the fields of the native catalog reads.
pub(crate) struct DetailView(Option<CallerView>);

impl DetailView {
    /// Resolves the view, unless `needed` says there is nothing to withhold.
    /// Without an admitted principal or a fresh view every detail is withheld.
    pub(crate) async fn resolve(
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        needed: bool,
    ) -> Result<Self, UnityCatalogError> {
        if !needed {
            return Ok(Self(None));
        }
        let Some(principal_id) = ctx.user_id.as_deref().filter(|id| !id.is_empty()) else {
            return Ok(Self(None));
        };
        let scope = control_plane_scope(ctx)?;
        Ok(Self(
            resolve_compiled_permissions(state, ctx)
                .await
                .filter(|permissions| permissions.fresh)
                .map(|permissions| {
                    CallerView::new(
                        permissions,
                        principal_id,
                        scope.metastore_id(),
                        &ctx.request_id,
                    )
                }),
        ))
    }

    /// Whether the caller meets `access`, the right to manage the object.
    pub(crate) fn shows(&self, access: &crate::catalog_access::CatalogAccess) -> bool {
        self.0.as_ref().is_some_and(|view| view.allows(access))
    }

    /// What the caller may see, if the view was resolved.
    pub(crate) fn visibility(&self) -> Option<crate::catalog_access::TableVisibility<'_>> {
        self.0.as_ref().map(CallerView::tables)
    }
}

/// Resolves the permission view that a table read or listing is evaluated on.
///
/// This runs before any object is consulted, so the response does not depend on
/// whether the object exists: a missing principal is `403`, and a view that is
/// unavailable or not fresh is `503`. Callers evaluate
/// [`crate::catalog_access::TableVisibility`] on the returned view.
pub(crate) async fn table_read_permissions(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<(Arc<CompiledPermissionSet>, String), UnityCatalogError> {
    let Some(principal_id) = ctx.user_id.as_deref().filter(|id| !id.is_empty()) else {
        return Err(UnityCatalogError::Forbidden {
            message: "table_read_denied:unauthenticated_principal".to_string(),
        });
    };
    match resolve_compiled_permissions(state, ctx).await {
        Some(permissions) if permissions.fresh => Ok((permissions, principal_id.to_string())),
        _ => Err(UnityCatalogError::ServiceUnavailable {
            message: "table_authorization_unavailable".to_string(),
        }),
    }
}

/// Refuses a request in a scope whose format-capability marker this binary
/// cannot serve for `access` (ADR-045 section 14.3): an invalid marker, a
/// marker bound to another scope, or one above this binary's reader level
/// (or, for writes, writer level).
pub(crate) async fn require_format_access(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    access: arco_catalog::authz::formats::FormatAccess,
) -> Result<(), UnityCatalogError> {
    let storage = scoped_storage(state, ctx)?;
    arco_catalog::authz::formats::load_format_gate(&storage, access)
        .await
        .map_err(map_catalog_error)?;
    Ok(())
}

/// Mutable format and bootstrap state must be observed even when a read
/// reuses an authority bound to this request's immutable scope.
pub(super) async fn catalog_reader_available(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<bool, UnityCatalogError> {
    require_format_access(state, ctx, arco_catalog::authz::formats::FormatAccess::Read).await?;
    if uses_control_v1_catalog_authority(state, ctx) {
        return Ok(true);
    }
    Ok(scoped_storage(state, ctx)?
        .head_raw(CatalogPaths::ROOT_MANIFEST)
        .await
        .map_err(|err| map_catalog_error(CatalogError::from(err)))?
        .is_some())
}

pub(crate) async fn authoritative_catalog_reader(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<Option<CatalogAuthority>, UnityCatalogError> {
    if !catalog_reader_available(state, ctx).await? {
        return Ok(None);
    }
    bind_read_authority(state, ctx).map(Some)
}

/// Resolves the request's catalog authority for a write, after the
/// production activation check (ADR-045 section 14.3).
pub(crate) async fn catalog_authority(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<CatalogAuthority, UnityCatalogError> {
    require_format_access(
        state,
        ctx,
        arco_catalog::authz::formats::FormatAccess::Write,
    )
    .await?;
    catalog_authority_unchecked(state, ctx).await
}

/// Resolves the request's catalog authority for a read, after the production
/// activation check for reads (ADR-045 section 14.3).
pub(crate) async fn catalog_authority_for_read(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<CatalogAuthority, UnityCatalogError> {
    require_format_access(state, ctx, arco_catalog::authz::formats::FormatAccess::Read).await?;
    bind_read_authority(state, ctx)
}

fn bind_read_authority(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<CatalogAuthority, UnityCatalogError> {
    let storage = scoped_storage(state, ctx)?;
    match state
        .catalog_authority_bindings
        .resolve(&ctx.tenant, &ctx.workspace)
    {
        // A read never initializes or writes: the existing-state constructor
        // only reads what is there.
        CatalogAuthorityKind::Legacy => Ok(CatalogAuthority::legacy_existing(
            storage.clone(),
            Arc::new(Tier1Compactor::new(storage)),
        )),
        CatalogAuthorityKind::ControlV1 => CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
            state.catalog_authority_bindings.as_ref(),
        )
        .map_err(map_catalog_error),
    }
}

async fn catalog_authority_unchecked(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<CatalogAuthority, UnityCatalogError> {
    let storage = scoped_storage(state, ctx)?;
    match state
        .catalog_authority_bindings
        .resolve(&ctx.tenant, &ctx.workspace)
    {
        CatalogAuthorityKind::Legacy => {
            CatalogAuthority::legacy(storage.clone(), Arc::new(Tier1Compactor::new(storage)))
                .await
                .map_err(map_catalog_error)
        }
        CatalogAuthorityKind::ControlV1 => CatalogAuthority::control_v1_bound(
            storage,
            StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
            state.catalog_authority_bindings.as_ref(),
        )
        .map_err(map_catalog_error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_errors_do_not_expose_internal_details() {
        let err = map_catalog_error(CatalogError::Storage {
            message: "gcs bucket prod-secret path tenant=acme/workspace=analytics/token"
                .to_string(),
        });

        match err {
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code,
                message,
                retry_after_seconds,
            } => {
                assert_eq!(error_code, "CATALOG_AUTHORITY_UNAVAILABLE");
                assert_eq!(message, "Service temporarily unavailable");
                assert_eq!(retry_after_seconds, 1);
                assert!(!message.contains("prod-secret"));
                assert!(!message.contains("tenant=acme"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn permission_view_failure_reasons_are_stable() {
        for (error, reason) in [
            (
                CatalogError::InvariantViolation {
                    message: "metastore latest watermark update is pending".to_string(),
                },
                "invariant_violation",
            ),
            (
                CatalogError::Storage {
                    message: "unreachable".to_string(),
                },
                "storage",
            ),
            (
                CatalogError::Serialization {
                    message: "corrupt".to_string(),
                },
                "serialization",
            ),
            (
                CatalogError::RequestFailed {
                    http_status: 403,
                    message: "denied".to_string(),
                },
                "denied",
            ),
            (
                CatalogError::RequestFailed {
                    http_status: 503,
                    message: "unavailable".to_string(),
                },
                "other",
            ),
            (
                CatalogError::Validation {
                    message: "invalid".to_string(),
                },
                "other",
            ),
        ] {
            assert_eq!(
                crate::permissions::permission_view_failure_reason(&error),
                reason,
                "{error:?}"
            );
        }
    }

    #[test]
    fn conflict_budget_exhaustion_is_retryable_unavailable_and_not_a_conflict() {
        match map_catalog_error(CatalogError::ConflictBudgetExhausted {
            message:
                "control catalog conflict retry budget exhausted after 1.5 seconds: head moved"
                    .to_string(),
        }) {
            UnityCatalogError::CatalogAuthorityUnavailable {
                error_code,
                message,
                retry_after_seconds,
            } => {
                assert_eq!(error_code, "CATALOG_WRITE_BUSY");
                assert!(!message.contains("head moved"));
                assert_eq!(retry_after_seconds, 1);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        assert!(matches!(
            map_catalog_error(CatalogError::CasFailed {
                message: "head moved".to_string(),
            }),
            UnityCatalogError::Conflict { .. }
        ));
    }
}
