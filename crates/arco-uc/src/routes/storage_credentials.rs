//! Storage credential UC adapter routes.

use std::collections::BTreeMap;

use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;

use arco_catalog::authz::privileges::Privilege;
use arco_catalog::metastore::events::{
    LifecycleState, MetastoreEvent, MetastoreMutation, StorageCredentialRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::storage_governance::StorageGovernanceState;

use crate::context::UnityCatalogRequestContext;
use crate::error::UnityCatalogError;
use crate::routes::common::{
    control_plane_scope, governance_mutation_view, map_catalog_error,
    publish_storage_governance_projection, require_authz, scoped_storage,
};
use crate::state::UnityCatalogState;

#[derive(Deserialize)]
struct CreateStorageCredentialRequest {
    credential_id: String,
    name: String,
    cloud: String,
    owner: String,
    secret_material_ref: Option<String>,
    encrypted_payload: Option<String>,
}

impl std::fmt::Debug for CreateStorageCredentialRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateStorageCredentialRequest")
            .field("credential_id", &self.credential_id)
            .field("name", &self.name)
            .field("cloud", &self.cloud)
            .field("owner", &self.owner)
            .field(
                "secret_material_ref",
                &self
                    .secret_material_ref
                    .as_ref()
                    .map(arco_core::Redacted::new),
            )
            .field(
                "encrypted_payload",
                &self
                    .encrypted_payload
                    .as_ref()
                    .map(arco_core::Redacted::new),
            )
            .finish()
    }
}

/// Storage credential route group.
pub fn routes() -> Router<UnityCatalogState> {
    Router::new()
        .route(
            "/storage-credentials",
            post(create_storage_credential).get(list_storage_credentials),
        )
        .route(
            "/storage-credentials/:credential_id",
            get(get_storage_credential),
        )
}

async fn create_storage_credential(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Json(request): Json<CreateStorageCredentialRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), UnityCatalogError> {
    require_storage_governance_admin(&state, &ctx).await?;
    // Self-heal before validating: republish any projection left stale by an
    // earlier commit whose synchronous publication failed (#362).
    publish_storage_governance_projection(&state, &ctx).await?;
    let ledger = ledger(&state, &ctx)?;
    let (metastore, sequence) = governance_mutation_view(&ledger).await?;
    let storage_state =
        StorageGovernanceState::from_metastore_state(&metastore).map_err(map_catalog_error)?;
    if storage_state
        .get_storage_credential(&request.credential_id)
        .map_err(map_catalog_error)?
        .is_some()
    {
        return Err(UnityCatalogError::Conflict {
            message: format!(
                "already exists: storage_credential {}",
                request.credential_id
            ),
        });
    }

    let scope = control_plane_scope(&ctx)?;
    let event = MetastoreEvent::new_scoped(
        &scope,
        ulid::Ulid::new().to_string(),
        sequence,
        MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
            credential_id: request.credential_id,
            name: request.name,
            cloud: request.cloud,
            owner: request.owner,
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: Utc::now().timestamp_millis(),
            properties: BTreeMap::new(),
            secret_material_ref: request.secret_material_ref,
            encrypted_payload: request.encrypted_payload,
        }),
    );
    ledger
        .append_event(&event)
        .await
        .map_err(map_catalog_error)?;
    // Commit-synchronous publication: the projection freshness rule requires
    // the published watermark to match the ledger exactly, so every committed
    // event must republish before vending can serve it (#362).
    publish_storage_governance_projection(&state, &ctx).await?;

    let MetastoreMutation::StorageCredentialUpserted(record) = event.mutation else {
        unreachable!("constructed storage credential event")
    };
    Ok((
        StatusCode::CREATED,
        Json(storage_credential_payload(
            &record,
            Some(event.event_id.as_str()),
        )),
    ))
}

async fn list_storage_credentials(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
) -> Result<(StatusCode, Json<serde_json::Value>), UnityCatalogError> {
    require_storage_governance_admin(&state, &ctx).await?;
    let ledger = ledger(&state, &ctx)?;
    let metastore = ledger.replay().await.map_err(map_catalog_error)?;
    let credentials = metastore
        .storage_credentials
        .values()
        .map(|record| storage_credential_payload(record, metastore.ledger_watermark.as_deref()))
        .collect::<Vec<_>>();

    Ok((
        StatusCode::OK,
        Json(json!({
            "storage_credentials": credentials,
            "ledger_watermark": metastore.ledger_watermark,
        })),
    ))
}

async fn get_storage_credential(
    State(state): State<UnityCatalogState>,
    Extension(ctx): Extension<UnityCatalogRequestContext>,
    Path(credential_id): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), UnityCatalogError> {
    require_storage_governance_admin(&state, &ctx).await?;
    let ledger = ledger(&state, &ctx)?;
    let metastore = ledger.replay().await.map_err(map_catalog_error)?;
    let Some(record) = metastore.storage_credentials.get(&credential_id) else {
        return Err(UnityCatalogError::NotFound {
            message: format!("not found: storage_credential {credential_id}"),
        });
    };

    Ok((
        StatusCode::OK,
        Json(storage_credential_payload(
            record,
            metastore.ledger_watermark.as_deref(),
        )),
    ))
}

pub(crate) fn storage_credential_payload(
    record: &StorageCredentialRecord,
    ledger_watermark: Option<&str>,
) -> serde_json::Value {
    json!({
        "credential_id": record.credential_id,
        "name": record.name,
        "cloud": record.cloud,
        "owner": record.owner,
        "lifecycle_state": record.lifecycle_state.as_str(),
        "updated_at": record.updated_at_ms,
        "ledger_watermark": ledger_watermark,
    })
}

fn ledger(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<MetastoreLedger, UnityCatalogError> {
    MetastoreLedger::new(scoped_storage(state, ctx)?).map_err(map_catalog_error)
}

async fn require_storage_governance_admin(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
) -> Result<(), UnityCatalogError> {
    let scope = control_plane_scope(ctx)?;
    require_authz(
        state,
        ctx,
        scope.metastore_id(),
        "METASTORE",
        Privilege::Manage,
        "storage_governance_denied",
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_credential_request_debug_redacts_deserialized_secrets() {
        let reference = "request-secret-reference-sentinel";
        let payload = "request-encrypted-payload-sentinel";
        let request: CreateStorageCredentialRequest = serde_json::from_value(json!({
            "credential_id": "cred-1",
            "name": "warehouse",
            "cloud": "s3",
            "owner": "owner",
            "secret_material_ref": reference,
            "encrypted_payload": payload,
        }))
        .expect("existing request JSON");
        assert_eq!(request.secret_material_ref.as_deref(), Some(reference));
        assert_eq!(request.encrypted_payload.as_deref(), Some(payload));
        let debug = format!("{request:?}");
        assert!(
            !debug.contains(reference),
            "secret_material_ref leaked in request Debug"
        );
        assert!(
            !debug.contains(payload),
            "encrypted_payload leaked in request Debug"
        );
    }
}
