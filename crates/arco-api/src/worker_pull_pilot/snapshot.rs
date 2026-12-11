//! Local worker-pull admission for one pre-pinned managed Delta read.

use arco_core::ScopedStorage;
use arco_core::managed_delta_snapshot::{
    MANAGED_DELTA_SNAPSHOT_PAYLOAD, MAX_PINNED_DELTA_VERSION, ManagedDeltaSnapshotBinding,
    ManagedDeltaSnapshotKey, is_snapshot_digest,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::context::RequestContext;
use crate::error::{ApiError, ApiResult};
use crate::server::{AppState, Server, table_read_storage_root, unity_catalog_context};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotInput {
    table_id: Uuid,
    delta_version: i64,
    expected_snapshot_id: String,
}

pub fn declaration(io: &Value, read_only: bool) -> ApiResult<Option<SnapshotInput>> {
    let Some(input) = io.get(MANAGED_DELTA_SNAPSHOT_PAYLOAD) else {
        return Ok(None);
    };
    let invalid =
        || ApiError::bad_request("managed Delta input requires one read-only explicit pin");
    if !read_only || io.as_object().is_none_or(|io| io.len() != 1) {
        return Err(invalid());
    }
    let pin: SnapshotInput = serde_json::from_value(input.clone()).map_err(|_| invalid())?;
    if !(0..=MAX_PINNED_DELTA_VERSION).contains(&pin.delta_version)
        || !is_snapshot_digest(&pin.expected_snapshot_id)
    {
        return Err(invalid());
    }
    Ok(Some(pin))
}

pub async fn bind(
    state: &AppState,
    ctx: &RequestContext,
    plan_id: &str,
    input: SnapshotInput,
) -> ApiResult<ManagedDeltaSnapshotBinding> {
    let workspace = state
        .worker_pull_pilot()
        .filter(|pilot| pilot.matches(&ctx.tenant, &ctx.workspace))
        .and_then(|pilot| pilot.snapshot_workspace.clone())
        .ok_or_else(|| {
            ApiError::from_status_and_message(
                503,
                "managed_delta_snapshot_workspace_mapping_unavailable",
            )
        })?;
    let uc = Server::unity_catalog_state(
        state,
        arco_uc::UnityCatalogConfig {
            table_reads_enabled: state.config.unity_catalog.table_reads_enabled,
            table_read_storage_root: table_read_storage_root(
                state.config.storage.bucket.as_deref(),
            ),
            ..Default::default()
        },
    );
    let (snapshot, reader_lease_ref) = arco_uc::routes::table_reads::retain_managed_delta_input(
        &uc,
        &unity_catalog_context(ctx),
        input.table_id,
        input.delta_version,
        &input.expected_snapshot_id,
        plan_id,
    )
    .await
    .map_err(|error| {
        use axum::response::IntoResponse as _;
        let message = error.to_string();
        ApiError::from_status_and_message(error.into_response().status().as_u16(), message)
    })?;
    Ok(ManagedDeltaSnapshotBinding {
        key: ManagedDeltaSnapshotKey {
            workspace,
            catalog_id: snapshot.catalog_id.to_string(),
            table_id: snapshot.table_id.to_string(),
            snapshot_id: snapshot.snapshot_id,
            delta_version: u64::try_from(snapshot.delta_version)
                .map_err(|_| ApiError::internal("verified Delta version is negative"))?,
        },
        reader_lease_ref,
        descriptor_sha256: snapshot.descriptor_sha256,
    })
}

pub(super) fn check_hold<'a>(
    storage: &'a ScopedStorage,
    plan_id: &'a str,
    input: &'a ManagedDeltaSnapshotBinding,
    now: DateTime<Utc>,
) -> futures::future::BoxFuture<'a, bool> {
    Box::pin(async move {
        let Some(reference) = input.arco_reference(storage) else {
            return false;
        };
        arco_catalog::managed_delta_snapshot::verify_reader_hold(
            storage,
            plan_id,
            &input.reader_lease_ref,
            &reference,
            now,
        )
        .await
        .is_ok()
    })
}
