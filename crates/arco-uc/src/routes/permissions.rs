//! Permission endpoints for the UC facade.

use std::{collections::BTreeMap, sync::Arc};

use axum::Json;
use axum::Router;
use axum::extract::{Extension, OriginalUri, Path, Query, State};
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::Uri;
use axum::routing::{get, put};

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::replay::MetastoreState;
use arco_catalog::{
    CatalogError,
    authz::compiler::{CompiledPermissionRow, CompiledPermissionSet},
};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::context::UnityCatalogRequestContext;
use crate::error::UnityCatalogError;
use crate::error::UnityCatalogErrorResponse;
use crate::error::UnityCatalogResult;
use crate::routes::common;
use crate::state::UnityCatalogState;

#[derive(Debug, Deserialize)]
/// Query parameters for `GET /permissions/{securable_type}/{full_name}`.
pub struct GetPermissionsQuery {
    /// Optional principal filter.
    pub principal: Option<String>,
}

/// Permission route group.
pub fn routes() -> Router<UnityCatalogState> {
    Router::new()
        .route(
            "/permissions/:securable_type/:full_name",
            get(get_permissions).patch(update_permissions),
        )
        .route(
            "/extensions/table-select-grants/:table_id/:principal_id",
            put(update_table_select).delete(update_table_select),
        )
}

/// `GET /permissions/{securable_type}/{full_name}` (Scope A).
///
/// # Errors
///
/// Returns an error when the securable cannot be resolved or permission reads are denied.
#[utoipa::path(
    get,
    path = "/permissions/{securable_type}/{full_name}",
    tag = "Permissions",
    params(
        ("securable_type" = String, Path, description = "Securable type"),
        ("full_name" = String, Path, description = "Securable full name"),
    ),
    responses(
        (status = 200, description = "Get permissions"),
        (status = 403, description = "Permission read denied", body = UnityCatalogErrorResponse),
    )
)]
pub async fn get_permissions(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path((securable_type, full_name)): Path<(String, String)>,
    Query(query): Query<GetPermissionsQuery>,
) -> UnityCatalogResult<(StatusCode, Json<serde_json::Value>)> {
    let object_type = securable_type.to_ascii_uppercase();
    let object_id = resolve_permission_object_id(&state, &ctx, &object_type, &full_name).await?;
    let compiled_permissions = require_manage(
        &state,
        &ctx,
        object_id.as_deref(),
        &object_type,
        None,
        "get_permissions",
    )
    .await?;

    let assignments = permission_assignments(
        &compiled_permissions,
        &object_type,
        object_id.as_deref(),
        query.principal.as_deref(),
    );
    let payload = json!({
        "privilege_assignments": assignments,
        "ledger_watermark": compiled_permissions.ledger_watermark,
        "group_snapshot_version": compiled_permissions.group_snapshot_version,
    });
    Ok((StatusCode::OK, Json(payload)))
}

async fn update_table_select(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path((table_id, principal_id)): Path<(String, String)>,
    method: Method,
) -> UnityCatalogResult<StatusCode> {
    if !Uuid::parse_str(&table_id).is_ok_and(|id| id.to_string() == table_id)
        || principal_id.trim().is_empty()
        || principal_id.len() > 256
        || principal_id.chars().any(char::is_control)
    {
        return Err(UnityCatalogError::BadRequest {
            message: "A canonical table UUID and a bounded principal ID are required".to_string(),
        });
    }
    if common::uses_control_v1_catalog_authority(&state, &ctx) {
        return Err(UnityCatalogError::NotImplemented {
            message: "table_select_grants_require_workspace_catalog".to_string(),
        });
    }
    let storage = common::scoped_storage(&state, &ctx)?;
    let ledger = MetastoreLedger::new(storage).map_err(common::map_catalog_error)?;
    let (metastore, sequence) = common::governance_mutation_view(&ledger).await?;
    require_manage(
        &state,
        &ctx,
        Some(&table_id),
        "TABLE",
        metastore.ledger_watermark.as_deref(),
        "table_select_grant",
    )
    .await?;

    let missing_table = || UnityCatalogError::NotFound {
        message: "table_not_found".to_string(),
    };
    let catalog = common::authoritative_catalog_reader(&state, &ctx)
        .await?
        .ok_or_else(missing_table)?;
    if catalog
        .get_table_by_id(&table_id)
        .await
        .map_err(common::map_catalog_error)?
        .is_none()
    {
        return Err(missing_table());
    }

    let actor = ctx
        .user_id
        .as_deref()
        .ok_or_else(|| UnityCatalogError::Forbidden {
            message: "table_select_grant:unauthenticated_principal".to_string(),
        })?;
    if let Some(record) = direct_select_change(
        &metastore,
        table_id,
        principal_id,
        actor,
        method == Method::PUT,
    )? {
        let scope = common::control_plane_scope(&ctx)?;
        ledger
            .append_event(&MetastoreEvent::new_scoped(
                &scope,
                ulid::Ulid::new().to_string(),
                sequence,
                MetastoreMutation::GrantUpserted(record),
            ))
            .await
            .map_err(common::map_catalog_error)?;
    }
    common::publish_storage_governance_projection(&state, &ctx).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn direct_select_change(
    metastore: &MetastoreState,
    table_id: String,
    principal_id: String,
    actor: &str,
    granting: bool,
) -> UnityCatalogResult<Option<GrantRecord>> {
    if granting {
        let principal = metastore
            .principals
            .get(&principal_id)
            .filter(|record| record.lifecycle_state == LifecycleState::Active)
            .ok_or_else(|| UnityCatalogError::NotFound {
                message: "active_workspace_principal_not_found".to_string(),
            })?;
        if matches!(
            principal.principal_kind,
            PrincipalKind::Group | PrincipalKind::ExternalSubject
        ) {
            return Err(UnityCatalogError::NotImplemented {
                message: "table_select_grant_principal_kind_unsupported".to_string(),
            });
        }
    }

    let matching_select = metastore.grants.values().filter(|record| {
        record.object_id == table_id
            && record.principal_id == principal_id
            && record.privilege.eq_ignore_ascii_case("SELECT")
    });
    let conflict = || UnityCatalogError::Conflict {
        message: "table_select_grant_requires_authority_reconciliation".to_string(),
    };
    let mut existing = None;
    for record in matching_select {
        if record.identity_cut.is_some() {
            return Err(conflict());
        }
        if record.lifecycle_state == LifecycleState::Deleted {
            continue;
        }
        if !record.object_type.eq_ignore_ascii_case("TABLE")
            || existing.is_some()
            || (granting && record.lifecycle_state == LifecycleState::Disabled)
        {
            return Err(conflict());
        }
        existing = Some(record);
    }
    let updated_at_ms = chrono::Utc::now().timestamp_millis();
    Ok(match (granting, existing) {
        (true, None) => Some(GrantRecord {
            grant_id: Uuid::now_v7().to_string(),
            object_id: table_id,
            object_type: "TABLE".to_string(),
            principal_id,
            privilege: Privilege::Select.as_str().to_string(),
            owner: actor.to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms,
            properties: BTreeMap::new(),
            identity_cut: None,
        }),
        (false, Some(record)) => Some(GrantRecord {
            lifecycle_state: LifecycleState::Deleted,
            owner: actor.to_string(),
            updated_at_ms,
            ..record.clone()
        }),
        _ => None,
    })
}

/// Requires `MANAGE` on a securable. `object_id` is `None` for an absent one,
/// which answers like one that the caller has no grant on.
async fn require_manage(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    object_id: Option<&str>,
    object_type: &str,
    ledger_watermark: Option<&str>,
    operation: &str,
) -> UnityCatalogResult<Arc<CompiledPermissionSet>> {
    let permissions = common::resolve_compiled_permissions(state, ctx)
        .await
        .ok_or_else(|| UnityCatalogError::Forbidden {
            message: format!("{operation}:permissions_unavailable"),
        })?;
    let denial = object_id.map_or_else(
        || {
            common::authz_context_denial_reason_for_watermark(
                Some(&permissions),
                ctx,
                ledger_watermark,
            )
            .or_else(|| Some("authz_absence_of_allow".to_string()))
        },
        |object_id| {
            common::authz_denial_reason_for_watermark(
                Some(&permissions),
                ctx,
                object_id,
                object_type,
                Privilege::Manage,
                ledger_watermark,
            )
        },
    );
    if let Some(reason) = denial {
        return Err(UnityCatalogError::Forbidden {
            message: format!("{operation}:{reason}"),
        });
    }
    Ok(permissions)
}

/// The object ID that grants on a securable use. For a catalog or schema it is
/// the stable ID that enforcement resolves the name to, and never the name, so
/// `None` when the name does not resolve.
async fn resolve_permission_object_id(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    object_type: &str,
    full_name: &str,
) -> UnityCatalogResult<Option<String>> {
    let by_id_only = matches!(object_type, "CATALOG" | "SCHEMA");
    let Some(reader) = common::authoritative_catalog_reader(state, ctx).await? else {
        return Ok((!by_id_only).then(|| full_name.to_string()));
    };

    let resolved = match object_type {
        "CATALOG" => reader
            .resolve_path(full_name, None)
            .await
            .map_err(common::map_catalog_error)?
            .catalog_id()
            .map(str::to_string),
        "SCHEMA" => {
            let Some((catalog_name, schema_name)) = parse_schema_full_name(full_name) else {
                return Ok(None);
            };
            reader
                .resolve_path(catalog_name, Some(schema_name))
                .await
                .map_err(common::map_catalog_error)?
                .schema_id()
                .map(str::to_string)
        }
        "TABLE" => {
            let Some((catalog_name, schema_name, table_name)) = parse_table_full_name(full_name)
            else {
                return Ok(Some(full_name.to_string()));
            };
            map_optional_object(
                reader
                    .get_table(catalog_name, schema_name, table_name)
                    .await,
            )?
            .map(|table| table.id)
        }
        _ => None,
    };

    Ok(resolved.or_else(|| (!by_id_only).then(|| full_name.to_string())))
}

fn map_optional_object<T>(
    result: Result<Option<T>, CatalogError>,
) -> UnityCatalogResult<Option<T>> {
    match result {
        Ok(value) => Ok(value),
        Err(CatalogError::NotFound { .. }) => Ok(None),
        Err(err) => Err(common::map_catalog_error(err)),
    }
}

fn parse_schema_full_name(full_name: &str) -> Option<(&str, &str)> {
    let mut parts = full_name.split('.');
    let catalog_name = parts.next()?;
    let schema_name = parts.next()?;
    parts
        .next()
        .is_none()
        .then_some((catalog_name, schema_name))
}

fn parse_table_full_name(full_name: &str) -> Option<(&str, &str, &str)> {
    let mut parts = full_name.split('.');
    let catalog_name = parts.next()?;
    let schema_name = parts.next()?;
    let table_name = parts.next()?;
    parts
        .next()
        .is_none()
        .then_some((catalog_name, schema_name, table_name))
}

fn permission_assignments(
    compiled_permissions: &CompiledPermissionSet,
    securable_type: &str,
    object_id: Option<&str>,
    principal_filter: Option<&str>,
) -> Vec<serde_json::Value> {
    let object_type = securable_type.to_ascii_uppercase();
    compiled_permissions
        .rows()
        .iter()
        .filter(|row| row.object_type.eq_ignore_ascii_case(&object_type))
        .filter(|row| object_id == Some(row.object_id.as_str()))
        .filter(|row| principal_filter.is_none_or(|principal| row.principal_id == principal))
        .map(permission_assignment)
        .collect()
}

fn permission_assignment(row: &CompiledPermissionRow) -> serde_json::Value {
    json!({
        "principal": row.principal_id,
        "privileges": [row.privilege.as_str()],
        "inherited_from": row.source_object_id,
        "source_principal": row.source_principal_id,
        "grant_option": row.grant_option,
    })
}

/// `PATCH /permissions/{securable_type}/{full_name}` (known UC operation; currently unsupported).
#[utoipa::path(
    patch,
    path = "/permissions/{securable_type}/{full_name}",
    tag = "Permissions",
    params(
        ("securable_type" = String, Path, description = "Securable type"),
        ("full_name" = String, Path, description = "Securable full name"),
    ),
    responses(
        (status = 501, description = "Operation not supported", body = UnityCatalogErrorResponse),
    )
)]
pub async fn update_permissions(
    method: Method,
    uri: Uri,
    original_uri: OriginalUri,
) -> UnityCatalogError {
    common::known_but_unsupported(&method, &uri, &original_uri)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::metastore::events::{GrantIdentityCut, PrincipalRecord};

    const TABLE: &str = "01936e4b-dece-79f9-bafe-973bcea9ef42";
    const READER: &str = "reader";
    const ACTOR: &str = "admin";

    fn grant(grant_id: &str, lifecycle_state: LifecycleState) -> GrantRecord {
        GrantRecord {
            grant_id: grant_id.into(),
            object_id: TABLE.into(),
            object_type: "table".into(),
            principal_id: READER.into(),
            privilege: "select".into(),
            owner: "original-admin".into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::from([("source".into(), "fixture".into())]),
            identity_cut: None,
        }
    }

    fn metastore(grants: impl IntoIterator<Item = GrantRecord>) -> MetastoreState {
        MetastoreState {
            grants: grants
                .into_iter()
                .map(|record| (record.grant_id.clone(), record))
                .collect(),
            ..MetastoreState::default()
        }
    }

    fn change(state: &MetastoreState, granting: bool) -> UnityCatalogResult<Option<GrantRecord>> {
        direct_select_change(state, TABLE.into(), READER.into(), ACTOR, granting)
    }

    fn identity_cut() -> GrantIdentityCut {
        GrantIdentityCut {
            tenant_id: "tenant".into(),
            identity_manifest_id: "manifest".into(),
            identity_sequence: 1,
            membership_revision: 1,
        }
    }

    #[test]
    fn direct_select_revokes_disabled_grant_and_retry_is_noop() {
        let disabled = grant("disabled", LifecycleState::Disabled);
        let mut state = metastore([disabled.clone()]);
        let tombstone = change(&state, false).unwrap().unwrap();
        assert!(tombstone.updated_at_ms > disabled.updated_at_ms);
        assert_eq!(
            tombstone,
            GrantRecord {
                lifecycle_state: LifecycleState::Deleted,
                owner: ACTOR.into(),
                updated_at_ms: tombstone.updated_at_ms,
                ..disabled
            }
        );
        state.grants.insert(tombstone.grant_id.clone(), tombstone);
        assert!(change(&state, false).unwrap().is_none());
        assert!(change(&MetastoreState::default(), false).unwrap().is_none());
    }

    #[test]
    fn direct_select_rejects_duplicate_live_grants() {
        use LifecycleState::{Active, Disabled};

        for (first, second) in [(Active, Active), (Active, Disabled), (Disabled, Disabled)] {
            let state = metastore([grant("first", first), grant("second", second)]);
            assert!(matches!(
                change(&state, false),
                Err(UnityCatalogError::Conflict { .. })
            ));
        }
    }

    #[test]
    fn direct_select_add_requires_revoke_of_disabled_grant() {
        let mut state = metastore([grant("disabled", LifecycleState::Disabled)]);
        state.principals.insert(
            READER.into(),
            PrincipalRecord {
                principal_id: READER.into(),
                name: READER.into(),
                principal_kind: PrincipalKind::User,
                owner: ACTOR.into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            },
        );
        assert!(matches!(
            change(&state, true),
            Err(UnityCatalogError::Conflict { .. })
        ));
        state.grants.get_mut("disabled").unwrap().lifecycle_state = LifecycleState::Deleted;
        let added = change(&state, true).unwrap().unwrap();
        assert_ne!(added.grant_id, "disabled");
        assert_eq!(added.lifecycle_state, LifecycleState::Active);
        state.grants.insert(added.grant_id.clone(), added);
        assert!(change(&state, true).unwrap().is_none());
    }

    #[test]
    fn direct_select_revoke_ignores_unrelated_grants() {
        let target = grant("target", LifecycleState::Active);
        let state = metastore([
            GrantRecord {
                principal_id: "other-reader".into(),
                identity_cut: Some(identity_cut()),
                ..grant("other-principal", LifecycleState::Active)
            },
            GrantRecord {
                object_id: "01936e4b-dece-79f9-bafe-973bcea9ef43".into(),
                ..grant("other-table", LifecycleState::Disabled)
            },
            GrantRecord {
                object_id: "catalog.schema.table".into(),
                identity_cut: Some(identity_cut()),
                ..grant("legacy-name", LifecycleState::Active)
            },
            GrantRecord {
                object_id: "catalog.schema".into(),
                object_type: "SCHEMA".into(),
                ..grant("ancestor", LifecycleState::Active)
            },
            GrantRecord {
                privilege: "MODIFY".into(),
                ..grant("other-privilege", LifecycleState::Active)
            },
            grant("deleted", LifecycleState::Deleted),
            target,
        ]);
        let tombstone = change(&state, false).unwrap().unwrap();
        assert_eq!(tombstone.grant_id, "target");
        assert_eq!(tombstone.lifecycle_state, LifecycleState::Deleted);
    }

    #[test]
    fn direct_select_preserves_identity_cut_and_type_conflicts() {
        use LifecycleState::{Active, Deleted, Disabled};

        for lifecycle in [Active, Disabled, Deleted] {
            let state = metastore([GrantRecord {
                identity_cut: Some(identity_cut()),
                ..grant("identity-bound", lifecycle)
            }]);
            assert!(matches!(
                change(&state, false),
                Err(UnityCatalogError::Conflict { .. })
            ));
        }
        for lifecycle in [Active, Disabled] {
            let state = metastore([GrantRecord {
                object_type: "SCHEMA".into(),
                ..grant("wrong-type", lifecycle)
            }]);
            assert!(matches!(
                change(&state, false),
                Err(UnityCatalogError::Conflict { .. })
            ));
        }
    }
}
