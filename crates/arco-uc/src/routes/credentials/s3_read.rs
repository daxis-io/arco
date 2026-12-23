use arco_catalog::Table;
use arco_catalog::catalog_authority::{CatalogAuthority, CatalogTableReadCut};
use arco_catalog::credential_vending::{CredentialOperation, MAX_CREDENTIAL_TTL_SECS};
use arco_catalog::managed_delta::{PLACEMENT_PROPERTY, resolve_analytical_storage};
use arco_catalog::metastore::events::LifecycleState;
use arco_catalog::metastore::publish::LOCATION_BEARING_TABLE_PROPERTIES;
use arco_catalog::storage_governance::PathAuthorityKind;
use arco_catalog::storage_governance::path_normalization::GovernedPath;
use arco_core::audit::DecisionAuditOutcome;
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
    MIN_DURATION_SECONDS, S3TableReadBinding, S3TableReadIssueRequest, S3TableReadProvider,
    S3TableReadSession, S3TableReadVending, STS_ISSUANCE_MARGIN, s3_directory, session_policy,
    valid_account_id,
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
    let target = table.target;
    let table_id = target.object_id.as_str();
    let authorization = authorize_path_access(
        state,
        ctx,
        &binding.url,
        CredentialOperation::Read,
        Some(target.clone()),
        Some(table.observed),
        requested_ttl,
    )
    .await?;
    let (catalog, cut) = verify_binding(state, ctx, table_id, binding, &authorization).await?;

    fence(&authorization, state, ctx, table_id).await?;
    fence_catalog(state, ctx, table_id, &catalog, &cut).await?;
    let ttl = requested_ttl.as_secs().min(binding.max_ttl_seconds);
    check_window(state, ctx, table_id, &authorization, ttl)?;
    let attempt = audit::admit_s3_table_read(
        state,
        ctx,
        table_id,
        &authorization.observed.published.ledger_watermark,
        authorization.tenant_identity_cut.as_ref(),
    )
    .await?;

    // The audit write may span a grant, governance or catalog change.
    let window = async {
        recheck_binding(state, ctx, &target, binding, &authorization, requested_ttl).await?;
        check_window(state, ctx, table_id, &authorization, ttl)
    }
    .await;
    let window = match window {
        Ok(window) => window,
        Err(error) => {
            audit::record_s3_mint_outcome(state, &attempt, DecisionAuditOutcome::Failed).await;
            return Err(error);
        }
    };
    let policy;
    let issue_request = match &binding.provider {
        S3TableReadProvider::Aws { role_arn, .. } => {
            policy = session_policy(&binding.url).ok_or_else(|| deny(state, ctx, table_id))?;
            S3TableReadIssueRequest::Aws {
                role_arn,
                policy: &policy,
                duration_seconds: window.duration_seconds,
            }
        }
        S3TableReadProvider::R2(target) => S3TableReadIssueRequest::R2 {
            target,
            prefix: target
                .prefix(&binding.url)
                .ok_or_else(|| deny(state, ctx, table_id))?,
            duration_seconds: window.duration_seconds,
        },
    };
    // A timeout or opaque AWS error may follow a mint with a lost response.
    let result =
        tokio::time::timeout(STS_ISSUANCE_MARGIN, vending.issuer.issue(issue_request)).await;
    let session = match result {
        Ok(Ok(session)) => session,
        Ok(Err(_)) if binding.provider.is_r2() => {
            audit::record_s3_mint_outcome(state, &attempt, DecisionAuditOutcome::Failed).await;
            return Err(provider_failed(state, ctx, table_id));
        }
        _ => return Err(provider_failed(state, ctx, table_id)),
    };
    let returned_at = Utc::now();
    // Issuer success proves minting even when the session is withheld.
    let acknowledged =
        audit::record_s3_mint_outcome(state, &attempt, DecisionAuditOutcome::Committed).await;
    if binding.provider.is_r2() && !acknowledged {
        return Err(audit::s3_mint_audit_unavailable(state, ctx, table_id));
    }
    if !complete_session(&session) || !window.accepts(returned_at, session.expires_at) {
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
    if response.status().is_success() {
        let mut decision = authorization.decision;
        decision.reason_code = "s3_table_read_response_prepared".into();
        audit::emit_credentials_decision(state, ctx, table_id, &decision);
    }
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
    fence_catalog(state, ctx, table_id, &catalog, &cut).await?;
    // Detect revocations that commit while the catalog cut is being read.
    fence(authorization, state, ctx, table_id).await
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
        || !binding
            .provider
            .matches_cloud(authorization.decision.provider.as_deref())
        || governance
            .list_external_locations()
            .iter()
            .any(|candidate| {
                candidate.lifecycle_state == LifecycleState::Active
                    && candidate.location_id != location.location_id
                    && overlaps_s3(&candidate.path.canonical_uri(), &scope, binding)
            })
        || governance.list_managed_roots().iter().any(|root| {
            root.lifecycle_state == LifecycleState::Active
                && overlaps_s3(&root.path.canonical_uri(), &scope, binding)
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
            other.id != table_id && overlapping_locations(state, ctx, other, &scope, binding)
        })
    {
        return Err(deny());
    }
    let is_delta = table
        .format
        .as_deref()
        .is_some_and(|format| format.eq_ignore_ascii_case("delta"));
    if binding.provider.is_r2() && !is_delta {
        return Err(deny());
    }
    if is_delta {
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
    binding: &S3TableReadBinding,
) -> bool {
    let root = state
        .config
        .table_read_storage_root
        .as_deref()
        .filter(|root| root.starts_with("s3://") && GovernedPath::parse(root).is_ok());
    let workspace = root.map(|root| {
        format!(
            "{}/tenant={}/workspace={}/",
            root.trim_end_matches('/'),
            ctx.tenant,
            ctx.workspace
        )
    });
    let overlaps = |path: &str| {
        if overlaps_s3(path, scope, binding) {
            return true;
        }
        let path = path.trim();
        if path.contains("://") || path.starts_with("//") {
            return false;
        }
        // Relative catalog locations can name keys from the configured bucket
        // root or the workspace prefix. Refuse either overlapping interpretation.
        let Some(root) = root else {
            return true;
        };
        std::iter::once(root)
            .chain(workspace.as_deref())
            .any(|base| {
                overlaps_s3(
                    &format!(
                        "{}/{}",
                        base.trim_end_matches('/'),
                        path.trim_start_matches('/')
                    ),
                    scope,
                    binding,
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
        || !overlaps_s3(&workspace, scope, binding)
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
    overlaps_s3(
        &format!("{workspace}{}", paths.table_root()),
        scope,
        binding,
    )
}

fn overlaps_s3(path: &str, scope: &GovernedPath, binding: &S3TableReadBinding) -> bool {
    let path = path.trim();
    if path.starts_with("//") {
        return overlaps_s3(&format!("https:{path}"), scope, binding);
    }
    if path.starts_with("arn:aws:s3:") || path.starts_with("arn:aws:s3-object-lambda:") {
        return true;
    }
    let Some((scheme, rest)) = path.split_once(':') else {
        return false;
    };
    // Recognize schemes that URL clients would recover by dropping controls.
    let name = scheme.trim_start_matches(|ch| ch <= ' ');
    let name = if name.contains(['\t', '\n', '\r']) {
        std::borrow::Cow::Owned(name.replace(['\t', '\n', '\r'], ""))
    } else {
        std::borrow::Cow::Borrowed(name)
    };
    let http = ["http", "https"]
        .iter()
        .any(|candidate| name.eq_ignore_ascii_case(candidate));
    let s3 = ["s3", "s3a", "s3n"]
        .iter()
        .any(|candidate| name.eq_ignore_ascii_case(candidate));
    let r2 = binding.provider.is_r2() && name.eq_ignore_ascii_case("r2");
    if !(http || s3 || r2) {
        return false;
    }
    let Some(rest) = rest.strip_prefix("//").filter(|_| scheme == name) else {
        return true;
    };
    let bound_bucket = binding
        .url
        .strip_prefix("s3://")
        .and_then(|url| url.split('/').next());
    if http {
        let Ok(uri) = path.parse::<Uri>() else {
            return true;
        };
        let Some(host) = uri.host() else {
            return true;
        };
        if host.contains('%') {
            return true;
        }
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let uri_path = uri.path();
        let key = uri_path.strip_prefix('/').unwrap_or(uri_path);
        let namespace = if binding.provider.is_r2() {
            r2_http_namespace(&host, key).and_then(|namespace| {
                namespace.map_or_else(
                    || s3_http_namespace(&host, key),
                    |namespace| Ok(Some(namespace)),
                )
            })
        } else {
            s3_http_namespace(&host, key)
        };
        let (bucket, key) = match namespace {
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
    let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
    // A port, user info or a non-general-purpose alias is ambiguous for an S3 URI.
    if authority.contains([':', '@', '%', '?', '#', '\\'])
        || authority
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        || s3_alias(authority)
    {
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

fn r2_http_namespace<'a>(host: &str, key: &'a str) -> Result<Option<(&'a str, &'a str)>, ()> {
    let Some(endpoint) = host.strip_suffix(".r2.cloudflarestorage.com") else {
        return Ok(None);
    };
    let account = endpoint
        .strip_suffix(".eu")
        .or_else(|| endpoint.strip_suffix(".fedramp"))
        .or_else(|| endpoint.strip_suffix(".us"))
        .unwrap_or(endpoint);
    if !valid_account_id(account) || key.is_empty() || ambiguous_s3_key(key) {
        return Err(());
    }
    Ok(Some(key.split_once('/').unwrap_or((key, ""))))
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
    // Path-style normalization can change the bucket itself, so check the
    // whole request path before trusting its first segment as the bucket.
    if virtual_bucket.is_none() && ambiguous_s3_key(key) {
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
        || ambiguous_s3_key(key)
        || GovernedPath::parse(&format!("s3://{bucket}/{key}"))
            .map_or(true, |other| scope.overlaps(&other))
}

fn ambiguous_s3_key(key: &str) -> bool {
    // Compare the raw spelling. Clients differ in decoding and normalization,
    // and one trailing delimiter is the only optional directory separator.
    key.contains(['%', '\\'])
        || key.bytes().any(|byte| byte.is_ascii_control())
        || !key.is_empty()
            && key
                .strip_suffix('/')
                .unwrap_or(key)
                .split('/')
                .any(|segment| matches!(segment, "" | "." | ".."))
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
