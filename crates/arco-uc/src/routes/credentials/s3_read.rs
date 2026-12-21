use arco_catalog::Table;
use arco_catalog::catalog_authority::{CatalogAuthority, CatalogTableReadCut};
use arco_catalog::credential_vending::{CredentialOperation, MAX_CREDENTIAL_TTL_SECS};
use arco_catalog::managed_delta::{PLACEMENT_PROPERTY, resolve_analytical_storage};
use arco_catalog::metastore::events::LifecycleState;
use arco_catalog::metastore::publish::LOCATION_BEARING_TABLE_PROPERTIES;
use arco_catalog::storage_governance::PathAuthorityKind;
use arco_catalog::storage_governance::path_normalization::GovernedPath;
use arco_core::{DeltaPaths, TableFormat};
use axum::Json;
use axum::http::{HeaderValue, Uri, header::CACHE_CONTROL};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use utoipa::ToSchema;

use super::{
    AuthorizedCredentialPath, TableAuthorization, authorize_path_access, credential_scope_denied,
};
use crate::audit;
use crate::context::UnityCatalogRequestContext;
use crate::error::{UnityCatalogError, UnityCatalogResult};
use crate::routes::common::{catalog_authority_for_read, map_catalog_error, scoped_storage};
use crate::s3_table_read::{
    MIN_DURATION_SECONDS, S3TableReadBinding, S3TableReadIssueRequest, S3TableReadSession,
    S3TableReadVending, STS_ISSUANCE_MARGIN, s3_directory, session_policy,
};
use crate::state::UnityCatalogState;

#[derive(Serialize, ToSchema)]
pub(super) struct TemporaryCredentials {
    aws_temp_credentials: Option<AwsCredentials>,
    expiration_time: Option<i64>,
    url: Option<String>,
}

#[derive(Serialize, ToSchema)]
struct AwsCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
}

pub(super) async fn vend(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table: TableAuthorization,
    vending: &S3TableReadVending,
    requested_ttl: std::time::Duration,
) -> UnityCatalogResult<Response> {
    let binding = &vending.binding;
    let table_id = table.target.object_id.clone();
    let table_id = table_id.as_str();
    let authorization = authorize_path_access(
        state,
        ctx,
        &binding.url,
        CredentialOperation::Read,
        Some(table.target.clone()),
        Some(table.observed),
        requested_ttl,
    )
    .await?;
    let (catalog, cut) = verify_binding(state, ctx, table_id, binding, &authorization).await?;
    let policy = session_policy(&binding.url).ok_or_else(|| deny(state, ctx, table_id))?;

    fence(&authorization, state, ctx, table_id).await?;
    fence_catalog(state, ctx, table_id, &catalog, &cut).await?;
    let ttl = requested_ttl.as_secs().min(binding.max_ttl_seconds);
    check_window(state, ctx, table_id, &authorization, ttl)?;
    audit::admit_s3_table_read(
        state,
        ctx,
        table_id,
        &authorization.observed.published.ledger_watermark,
        authorization.tenant_identity_cut.as_ref(),
    )
    .await?;

    // The audit write may span a grant, governance or catalog change.
    let target = table.target;
    recheck_binding(state, ctx, &target, binding, &authorization, requested_ttl).await?;
    let window = check_window(state, ctx, table_id, &authorization, ttl)?;
    let session = tokio::time::timeout(
        STS_ISSUANCE_MARGIN,
        vending.issuer.issue(S3TableReadIssueRequest {
            role_arn: &binding.role_arn,
            policy: &policy,
            duration_seconds: window.duration_seconds,
        }),
    )
    .await
    .map_err(|_| provider_failed(state, ctx, table_id))?
    .map_err(|_| provider_failed(state, ctx, table_id))?;
    if !complete_session(&session) || !window.accepts(Utc::now(), session.expires_at) {
        return Err(provider_failed(state, ctx, table_id));
    }

    recheck_binding(state, ctx, &target, binding, &authorization, requested_ttl).await?;
    if !window.accepts(Utc::now(), session.expires_at) {
        return Err(provider_failed(state, ctx, table_id));
    }

    let response = (
        [(CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(TemporaryCredentials {
            aws_temp_credentials: Some(AwsCredentials {
                access_key_id: session.access_key_id.into_inner(),
                secret_access_key: session.secret_access_key.into_inner(),
                session_token: session.session_token.into_inner(),
            }),
            expiration_time: Some(session.expires_at.timestamp_millis()),
            url: Some(binding.url.clone()),
        }),
    )
        .into_response();
    let mut decision = authorization.decision;
    decision.reason_code = "s3_table_read_delivered".into();
    audit::emit_credentials_decision(state, ctx, table_id, &decision);
    Ok(response)
}

async fn recheck_binding(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    target: &super::CredentialAuthzTarget,
    binding: &S3TableReadBinding,
    authorization: &AuthorizedCredentialPath,
    requested_ttl: std::time::Duration,
) -> UnityCatalogResult<()> {
    let table_id = &target.object_id;
    fence(authorization, state, ctx, table_id).await?;
    let current = authorize_path_access(
        state,
        ctx,
        &binding.url,
        CredentialOperation::Read,
        Some(target.clone()),
        None,
        requested_ttl,
    )
    .await?;
    let (catalog, cut) = verify_binding(state, ctx, table_id, binding, &current).await?;
    fence(authorization, state, ctx, table_id).await?;
    fence_catalog(state, ctx, table_id, &catalog, &cut).await
}

async fn verify_binding(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    binding: &S3TableReadBinding,
    authorization: &AuthorizedCredentialPath,
) -> UnityCatalogResult<(CatalogAuthority, CatalogTableReadCut)> {
    let url = &binding.url;
    let deny = || deny(state, ctx, table_id);
    let scope = GovernedPath::parse(url).map_err(|_| deny())?;
    let governance = &authorization.observed.published.state;
    let authority = governance
        .authority_for_path(&ctx.workspace, url)
        .map_err(|_| deny())?;
    let location = governance
        .get_external_location(&binding.external_location_id)
        .ok_or_else(deny)?;
    if authority.authority_kind != PathAuthorityKind::ExternalLocation
        || authority.object_id != binding.external_location_id
        || authorization.decision.authorized_path_prefixes.as_slice() != [url.as_str()]
        || location.lifecycle_state != LifecycleState::Active
        || location.credential_id != binding.storage_credential_id
        || !matches!(
            authorization.decision.provider.as_deref(),
            Some("s3" | "aws")
        )
        || governance
            .list_external_locations()
            .iter()
            .any(|candidate| {
                candidate.lifecycle_state == LifecycleState::Active
                    && candidate.location_id != location.location_id
                    && candidate.path.overlaps(&scope)
            })
        || governance.list_managed_roots().iter().any(|root| {
            root.lifecycle_state == LifecycleState::Active && root.path.overlaps(&scope)
        })
        || state
            .managed_delta_storage
            .as_ref()
            .is_some_and(|root| root.overlaps_path(&scope))
    {
        return Err(deny());
    }

    let catalog = catalog_authority_for_read(state, ctx).await?;
    let (cut, tables) = catalog
        .tables_at_current_cut()
        .await
        .map_err(map_catalog_error)?;
    let mut registered = tables.iter().filter(|table| table.id == table_id);
    let table = registered.next().ok_or_else(deny)?;
    if registered.next().is_some()
        || table.table_type.as_deref() != Some("EXTERNAL")
        || table.location.as_deref().and_then(s3_directory).as_ref() != Some(url)
        || table
            .properties
            .as_ref()
            .is_some_and(|properties| properties.contains_key(PLACEMENT_PROPERTY))
        || tables.iter().any(|other| {
            other.id != table_id && overlapping_locations(state, ctx, other, &scope, url)
        })
    {
        return Err(deny());
    }
    if table
        .format
        .as_deref()
        .is_some_and(|format| format.eq_ignore_ascii_case("delta"))
    {
        let storage = scoped_storage(state, ctx)?;
        if resolve_analytical_storage(state.managed_delta_storage.as_ref(), &storage, table)
            .await
            .map_err(map_catalog_error)?
            .is_some()
        {
            return Err(deny());
        }
    }
    Ok((catalog, cut))
}

fn overlapping_locations(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table: &Table,
    scope: &GovernedPath,
    url: &str,
) -> bool {
    let root = state
        .config
        .table_read_storage_root
        .as_deref()
        .filter(|root| root.starts_with("s3://"));
    let workspace = root.map(|root| {
        format!(
            "{}/tenant={}/workspace={}/",
            root.trim_end_matches('/'),
            ctx.tenant,
            ctx.workspace
        )
    });
    let overlaps = |path: &str| {
        if overlaps_s3(path, scope, url) {
            return true;
        }
        let path = path.trim();
        if path.contains("://") || path.starts_with("//") {
            return false;
        }
        // Relative catalog locations can name keys from the configured bucket
        // root or the workspace prefix. Refuse either overlapping interpretation.
        [root, workspace.as_deref()]
            .into_iter()
            .flatten()
            .any(|base| {
                overlaps_s3(
                    &format!(
                        "{}/{}",
                        base.trim_end_matches('/'),
                        path.trim_start_matches('/')
                    ),
                    scope,
                    url,
                )
            })
    };
    let location = table.location.as_deref();
    if location.is_some_and(overlaps)
        || table.properties.as_ref().is_some_and(|properties| {
            LOCATION_BEARING_TABLE_PROPERTIES
                .iter()
                .any(|key| properties.get(*key).is_some_and(|path| overlaps(path)))
        })
    {
        return true;
    }
    let Some(workspace) = workspace else {
        return false;
    };
    if TableFormat::effective(table.format.as_deref()).ok() != Some(TableFormat::Delta)
        || table
            .properties
            .as_ref()
            .is_some_and(|properties| properties.contains_key(PLACEMENT_PROPERTY))
        || !overlaps_s3(&workspace, scope, url)
    {
        return false;
    }
    // The legacy Delta coordinator maps registered paths into the workspace store.
    let Ok(id) = uuid::Uuid::parse_str(&table.id) else {
        return true;
    };
    let Ok(paths) = DeltaPaths::from_table_location(id, location, &ctx.tenant, &ctx.workspace)
    else {
        return true;
    };
    overlaps_s3(&format!("{workspace}{}", paths.table_root()), scope, url)
}

fn overlaps_s3(path: &str, scope: &GovernedPath, url: &str) -> bool {
    let path = path.trim();
    let Some((scheme, rest)) = path.split_once("://") else {
        return path.starts_with("arn:aws:s3:")
            || path.starts_with("arn:aws:s3-object-lambda:")
            || path.starts_with("//") && overlaps_s3(&format!("https:{path}"), scope, url);
    };
    let bound_bucket = url
        .strip_prefix("s3://")
        .and_then(|url| url.split('/').next());
    if ["http", "https"]
        .iter()
        .any(|name| scheme.eq_ignore_ascii_case(name))
    {
        let Ok(uri) = path.parse::<Uri>() else {
            return true;
        };
        let Some(host) = uri.host() else {
            return true;
        };
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let uri_path = uri.path();
        let key = uri_path.strip_prefix('/').unwrap_or(uri_path);
        let (bucket, key) = match s3_http_namespace(&host, key) {
            Ok(Some(namespace)) => namespace,
            Ok(None) if bound_bucket == Some(host.as_str()) => (host.as_str(), key),
            Ok(None) => return false,
            Err(()) => return true,
        };
        return bound_bucket == Some(bucket)
            && overlaps_s3_key(
                scope,
                bucket,
                key,
                uri.query().is_some() || path.contains('#'),
            );
    }
    if !["s3", "s3a", "s3n"]
        .iter()
        .any(|name| scheme.eq_ignore_ascii_case(name))
    {
        return false;
    }
    let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
    // A port, user info or a non-general-purpose alias is ambiguous for an S3 URI.
    if authority.contains([':', '@', '%', '?', '#']) || s3_alias(authority) {
        return true;
    }
    let bucket = authority.trim_end_matches('.').to_ascii_lowercase();
    bound_bucket == Some(bucket.as_str())
        && overlaps_s3_key(scope, &bucket, key, key.contains(['?', '#']))
}

fn s3_alias(bucket: &str) -> bool {
    let bucket = bucket.to_ascii_lowercase();
    ["-s3alias", "--ol-s3", ".mrap", "--x-s3", "--table-s3"]
        .iter()
        .any(|suffix| bucket.ends_with(suffix))
}

fn s3_http_namespace<'a>(host: &'a str, key: &'a str) -> Result<Option<(&'a str, &'a str)>, ()> {
    let Some(endpoint) = [".amazonaws.com", ".amazonaws.com.cn", ".api.aws"]
        .iter()
        .find_map(|suffix| host.strip_suffix(suffix))
    else {
        return Ok(None);
    };

    // The bucket, when present in the host, precedes the S3 service label.
    let service = endpoint
        .rsplit_once(".s3.")
        .map(|(bucket, _)| (Some(bucket), "s3"))
        .or_else(|| {
            let (bucket, _) = endpoint.rsplit_once(".s3-")?;
            let service = endpoint
                .strip_prefix(bucket)?
                .strip_prefix('.')?
                .split('.')
                .next()?;
            Some((Some(bucket), service))
        })
        .or_else(|| {
            endpoint
                .strip_suffix(".s3")
                .map(|bucket| (Some(bucket), "s3"))
        })
        .unwrap_or_else(|| (None, endpoint.split('.').next().unwrap_or_default()));
    let (virtual_bucket, service) = service;
    if service != "s3" && !service.starts_with("s3-") {
        return Ok(None);
    }
    if endpoint.rsplit('.').next() == Some("vpce") {
        return Err(());
    }
    if !matches!(
        service,
        "s3" | "s3-fips" | "s3-accelerate" | "s3-website" | "s3-external-1"
    ) && !service.starts_with("s3-website-")
        && !service
            .strip_prefix("s3-")
            .is_some_and(crate::s3_table_read::valid_region)
    {
        // Access points and other endpoint types do not expose a bucket identity here.
        return Err(());
    }
    let (bucket, key) = virtual_bucket.map_or_else(
        || key.split_once('/').unwrap_or((key, "")),
        |bucket| (bucket, key),
    );
    if bucket.is_empty() || bucket.contains('%') || s3_alias(bucket) {
        return Err(());
    }
    Ok(Some((bucket, key)))
}

fn overlaps_s3_key(scope: &GovernedPath, bucket: &str, key: &str, ambiguous: bool) -> bool {
    ambiguous
        || GovernedPath::parse(&format!("s3://{bucket}/{key}"))
            .map_or(true, |other| scope.overlaps(&other))
}

async fn fence(
    authorization: &AuthorizedCredentialPath,
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
) -> UnityCatalogResult<()> {
    authorization
        .revalidate(state, ctx)
        .await
        .inspect_err(|error| {
            let reason = if matches!(error, UnityCatalogError::Forbidden { .. }) {
                "authz_stale_identity_cut"
            } else {
                "credential_scope_unavailable"
            };
            audit::emit_credentials_deny(state, ctx, table_id, reason);
        })
}

async fn fence_catalog(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    catalog: &CatalogAuthority,
    checked_cut: &CatalogTableReadCut,
) -> UnityCatalogResult<()> {
    let latest = catalog.table_read_cut().await.map_err(map_catalog_error)?;
    if &latest != checked_cut {
        let reason = "credential_scope_unavailable";
        audit::emit_credentials_deny(state, ctx, table_id, reason);
        return Err(UnityCatalogError::ServiceUnavailable {
            message: reason.into(),
        });
    }
    Ok(())
}

fn deny(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
) -> UnityCatalogError {
    let reason = "s3_table_read_binding_mismatch";
    audit::emit_credentials_deny(state, ctx, table_id, reason);
    credential_scope_denied(reason, None)
}

struct SessionWindow {
    duration_seconds: i32,
    expires_by: DateTime<Utc>,
}

impl SessionWindow {
    fn accepts(&self, returned_at: DateTime<Utc>, expires_at: DateTime<Utc>) -> bool {
        returned_at < expires_at
            && expires_at <= self.expires_by
            && expires_at - returned_at <= TimeDelta::seconds(i64::from(self.duration_seconds))
    }
}

fn session_window(
    observed_at: DateTime<Utc>,
    now: DateTime<Utc>,
    ttl: u64,
) -> Option<SessionWindow> {
    let margin = TimeDelta::from_std(STS_ISSUANCE_MARGIN).ok()?;
    let governance =
        TimeDelta::from_std(std::time::Duration::from_secs(MAX_CREDENTIAL_TTL_SECS)).ok()?;
    let deadline = observed_at.checked_add_signed(governance)?;
    let latest_start = now.checked_add_signed(margin)?;
    let duration = (deadline - latest_start)
        .num_seconds()
        .min(i64::try_from(ttl).ok()?);
    if duration < i64::try_from(MIN_DURATION_SECONDS).ok()? {
        return None;
    }
    Some(SessionWindow {
        duration_seconds: i32::try_from(duration).ok()?,
        expires_by: latest_start.checked_add_signed(TimeDelta::seconds(duration))?,
    })
}

fn check_window(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
    authorization: &AuthorizedCredentialPath,
    ttl: u64,
) -> UnityCatalogResult<SessionWindow> {
    if ttl < MIN_DURATION_SECONDS {
        let reason = "credential_ttl_too_short";
        audit::emit_credentials_deny(state, ctx, table_id, reason);
        return Err(credential_scope_denied(reason, None));
    }
    session_window(authorization.observed.observed_at, Utc::now(), ttl).ok_or_else(|| {
        let reason = "credential_governance_window_too_short";
        audit::emit_credentials_deny(state, ctx, table_id, reason);
        UnityCatalogError::ServiceUnavailable {
            message: reason.into(),
        }
    })
}

fn provider_failed(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: &str,
) -> UnityCatalogError {
    let reason = "credential_provider_failed";
    audit::emit_credentials_deny(state, ctx, table_id, reason);
    UnityCatalogError::ServiceUnavailable {
        message: reason.into(),
    }
}

fn complete_session(session: &S3TableReadSession) -> bool {
    [
        &session.access_key_id,
        &session.secret_access_key,
        &session.session_token,
    ]
    .into_iter()
    .all(|value| {
        let value = value.expose_str();
        !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minimum_duration_fits_only_with_the_full_issuance_margin() {
        let cut = DateTime::UNIX_EPOCH;
        let clock = cut + TimeDelta::seconds(2690);
        let deadline = cut + TimeDelta::seconds(3600);
        assert!(session_window(cut, clock, 899).is_none());
        let window = session_window(cut, clock, 900).unwrap();
        assert_eq!(window.duration_seconds, 900);
        assert_eq!(window.expires_by, deadline);
        assert!(session_window(cut, clock + TimeDelta::milliseconds(1), 1200).is_none());
        assert_eq!(
            session_window(cut, clock - TimeDelta::seconds(1), 1200)
                .unwrap()
                .duration_seconds,
            901
        );
        let issuer_returned = clock + TimeDelta::seconds(5);
        let actual_expiry = issuer_returned + TimeDelta::seconds(900);
        assert!(window.accepts(issuer_returned, actual_expiry));
        assert!(!window.accepts(issuer_returned, actual_expiry + TimeDelta::milliseconds(1)));
        let last_issuer_return = clock + TimeDelta::seconds(10);
        assert!(window.accepts(last_issuer_return, deadline));
        // The same provider expiry must be checked again at disclosure.
        assert!(!window.accepts(deadline, deadline));
        let late = clock + TimeDelta::seconds(11);
        assert!(!window.accepts(late, late + TimeDelta::seconds(900)));
    }
}
