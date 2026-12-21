use arco_catalog::catalog_authority::{CatalogAuthority, CatalogTableReadCut};
use arco_catalog::credential_vending::{CredentialOperation, MAX_CREDENTIAL_TTL_SECS};
use arco_catalog::managed_delta::{PLACEMENT_PROPERTY, resolve_analytical_storage};
use arco_catalog::metastore::events::LifecycleState;
use arco_catalog::storage_governance::PathAuthorityKind;
use arco_catalog::storage_governance::path_normalization::GovernedPath;
use axum::Json;
use axum::http::{HeaderValue, header::CACHE_CONTROL};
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
    S3TableReadVending, s3_directory, session_policy,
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
    let Some((duration_seconds, deadline)) =
        session_window(authorization.observed.observed_at, Utc::now(), ttl)
    else {
        audit::emit_credentials_deny(state, ctx, table_id, "credential_ttl_too_short");
        return Err(credential_scope_denied("credential_ttl_too_short", None));
    };
    let result = vending
        .issuer
        .issue(S3TableReadIssueRequest {
            role_arn: &binding.role_arn,
            policy: &policy,
            duration_seconds,
        })
        .await;

    fence(&authorization, state, ctx, table_id).await?;
    let session = result.map_err(|_| provider_failed(state, ctx, table_id))?;

    // Reload the projection and permissions as well as the catalog registration.
    // The catalog's selected table state is independent of the metastore ledger.
    let current = authorize_path_access(
        state,
        ctx,
        &binding.url,
        CredentialOperation::Read,
        Some(table.target),
        None,
        requested_ttl,
    )
    .await?;
    let (catalog, current_cut) = verify_binding(state, ctx, table_id, binding, &current).await?;
    fence(&authorization, state, ctx, table_id).await?;
    fence_catalog(state, ctx, table_id, &catalog, &current_cut).await?;

    if !complete_session(&session)
        || session.expires_at <= Utc::now()
        || session.expires_at > deadline
    {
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
            other.id != table_id
                && other
                    .location
                    .as_deref()
                    .is_some_and(|path| overlaps_s3(path, &scope, url))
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

fn overlaps_s3(path: &str, scope: &GovernedPath, url: &str) -> bool {
    let Some((scheme, rest)) = path.split_once("://") else {
        return false;
    };
    if !["s3", "s3a", "s3n"]
        .iter()
        .any(|s| scheme.eq_ignore_ascii_case(s))
    {
        return false;
    }
    let authority = rest.split('/').next().unwrap_or_default();
    let same_bucket = url
        .strip_prefix("s3://")
        .and_then(|value| value.split('/').next())
        .is_some_and(|bucket| bucket.eq_ignore_ascii_case(authority));
    // A query or fragment can be interpreted as URI syntax or as a key byte.
    if same_bucket && rest.contains(['?', '#']) {
        return true;
    }
    GovernedPath::parse(&format!("s3://{rest}")).map_or(same_bucket, |other| scope.overlaps(&other))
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

fn session_window(
    observed_at: DateTime<Utc>,
    now: DateTime<Utc>,
    ttl: u64,
) -> Option<(i32, DateTime<Utc>)> {
    let governance_deadline = observed_at
        + TimeDelta::from_std(std::time::Duration::from_secs(MAX_CREDENTIAL_TTL_SECS)).ok()?;
    let deadline = governance_deadline.min(now + TimeDelta::seconds(i64::try_from(ttl).ok()?));
    let remaining_seconds = (deadline - now).num_seconds();
    let minimum = i64::try_from(MIN_DURATION_SECONDS).ok()?;
    if remaining_seconds < minimum {
        return None;
    }
    // Leave one second for STS to establish the session when the budget permits.
    Some((
        i32::try_from((remaining_seconds - 1).max(minimum)).ok()?,
        deadline,
    ))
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
    fn sts_duration_respects_the_minimum_and_both_deadlines() {
        let observed_at = DateTime::UNIX_EPOCH;
        let now = observed_at + TimeDelta::seconds(2700);
        assert!(session_window(observed_at, now, 899).is_none());
        assert_eq!(
            session_window(observed_at, now, 3600),
            Some((900, observed_at + TimeDelta::seconds(3600)))
        );
        assert!(session_window(observed_at, now + TimeDelta::milliseconds(1), 3600).is_none());
        assert_eq!(
            session_window(observed_at, observed_at, 1200),
            Some((1199, observed_at + TimeDelta::seconds(1200)))
        );
    }
}
