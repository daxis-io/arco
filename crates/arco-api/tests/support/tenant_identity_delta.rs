//! Signed pinned reads against a proof-only tenant identity permission source.

use std::sync::{Arc, Mutex};

use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::metastore::events::PrincipalKind;
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::state_store::identity_probe::{IdentityMutation, PrincipalIdentityStore};
use arco_catalog::{CatalogError, Result};
use arco_core::IdentityStorage;
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_delta::DeltaCommitCoordinator;
use arco_uc::{CompiledPermissionSource, MetastorePermissionSource};
use axum::http::StatusCode;
use serde_json::json;
use uuid::Uuid;

use super::{
    JWT_ISSUER, READER, STORAGE_ROOT, ServerBuilder, TENANT, WORKSPACE, commit_delta,
    delta_orders_commit, event_streams::seed_activity_table, extension_path, managed_delta_fixture,
    post_json, production_rs256_config, table_read_rs256_jwt,
};

struct TenantIdentityPermissions {
    identity: Arc<PrincipalIdentityStore>,
    workspace: MetastorePermissionSource,
    disable_after: Mutex<Option<(usize, String)>>,
}

impl TenantIdentityPermissions {
    fn disable_on_observation(&self) -> Option<String> {
        let mut disable_after = self.disable_after.lock().unwrap();
        let (remaining, _) = disable_after.as_mut()?;
        *remaining -= 1;
        if *remaining == 0 {
            return disable_after.take().map(|(_, principal)| principal);
        }
        None
    }
}

#[async_trait::async_trait]
impl CompiledPermissionSource for TenantIdentityPermissions {
    fn requires_tenant_identity_cut(&self, _tenant: &str, _workspace: &str) -> bool {
        true
    }

    async fn compiled_permissions(
        &self,
        tenant: &str,
        workspace: &str,
    ) -> Result<Arc<CompiledPermissionSet>> {
        if (tenant, workspace) != (TENANT, WORKSPACE) {
            return Err(CatalogError::Validation {
                message: "foreign test identity scope".into(),
            });
        }
        let cut = self.identity.current_token().await?;
        let identity = self.identity.replay_at(cut.clone()).await?;
        let permissions = self
            .workspace
            .compiled_permissions(tenant, workspace)
            .await?;
        if self.identity.current_token().await? != cut {
            return Err(CatalogError::Validation {
                message: "tenant identity changed during permission resolution".into(),
            });
        }
        let rows = permissions
            .rows()
            .iter()
            .filter(|row| {
                identity
                    .resolve_active_principal(JWT_ISSUER, &row.principal_id)
                    .is_some()
            })
            .cloned()
            .collect();
        let view = CompiledPermissionSet::new(
            &permissions.ledger_watermark,
            cut.authority_manifest_id(),
            permissions.fresh,
            rows,
        )
        .with_tenant_identity_cut(cut);
        if let Some(principal_id) = self.disable_on_observation() {
            self.identity
                .commit(IdentityMutation::Disable { principal_id }, None)
                .await?;
        }
        Ok(Arc::new(view))
    }
}

#[tokio::test]
async fn tenant_principal_disablement_fences_in_flight_and_pinned_delta_reads() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (fixture, owner, paths) =
        managed_delta_fixture(backend.clone(), STORAGE_ROOT, WORKSPACE).await;
    let table = fixture.table_id.as_str();
    let jwt = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    for (version, amounts) in [(0, &[1_000, -200][..]), (1, &[300][..])] {
        let payload = delta_orders_commit(&fixture, &paths, version, amounts, None).await;
        commit_delta(&owner, table, &jwt, version, &payload).await;
    }

    let identity = Arc::new(
        PrincipalIdentityStore::new(IdentityStorage::new(backend.clone(), TENANT).unwrap())
            .unwrap(),
    );
    let permissions = Arc::new(TenantIdentityPermissions {
        identity: identity.clone(),
        workspace: MetastorePermissionSource::new(backend.clone()),
        disable_after: Mutex::new(None),
    });
    let router = tenant_read_router(backend, permissions.clone(), table);
    let describe = extension_path("table-descriptors", table);
    let (status, _) = post_json(&router, &describe, &jwt, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (onboarded, identity_cut) = identity
        .commit(
            IdentityMutation::Onboard {
                name: "Revenue reader".into(),
                kind: PrincipalKind::User,
                issuer: JWT_ISSUER.into(),
                subject: READER.into(),
            },
            None,
        )
        .await
        .unwrap();
    let (status, descriptor) =
        post_json(&router, &describe, &jwt, json!({"delta_version": 0})).await;
    assert_eq!(status, StatusCode::OK, "{descriptor}");
    let snapshot = descriptor.get("input_identity").unwrap();
    let request = json!({
        "delta_version": 0,
        "expected_snapshot_id": snapshot.get("snapshot_id").unwrap(),
    });
    let read = extension_path("table-reads", table);
    let (status, bundle) = post_json(&router, &read, &jwt, request.clone()).await;
    assert_eq!(status, StatusCode::OK, "{bundle}");
    assert_eq!(bundle.get("input_identity"), Some(snapshot));

    let ledger = MetastoreLedger::new(fixture.storage).unwrap();
    let grant_cut = ledger.latest_watermark().await.unwrap();
    // The reader authorizes the table and path both before and after collecting
    // the bytes. Advance identity just after the fourth observation completes.
    *permissions.disable_after.lock().unwrap() = Some((4, onboarded.principal_id));
    let (status, denied) = post_json(&router, &read, &jwt, request.clone()).await;
    assert_ne!(identity.current_token().await.unwrap(), identity_cut);
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert!(
        denied.to_string().contains("authz_stale_identity_cut"),
        "{denied}"
    );
    let (status, denied) = post_json(&router, &read, &jwt, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(ledger.latest_watermark().await.unwrap(), grant_cut);
}

#[tokio::test]
async fn tenant_principal_disablement_fences_an_admitted_event_batch() {
    const RECORDER: &str = "event_recorder";
    const BATCH: &str = "/api/v1/event-streams/query-activity/events/batch";
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let fixture = seed_activity_table(backend.clone(), STORAGE_ROOT, WORKSPACE, RECORDER).await;
    let identity = Arc::new(
        PrincipalIdentityStore::new(IdentityStorage::new(backend.clone(), TENANT).unwrap())
            .unwrap(),
    );
    let (recorder, cut) = identity
        .commit(
            IdentityMutation::Onboard {
                name: "Event recorder".into(),
                kind: PrincipalKind::ServicePrincipal,
                issuer: JWT_ISSUER.into(),
                subject: RECORDER.into(),
            },
            None,
        )
        .await
        .unwrap();
    let permissions = Arc::new(TenantIdentityPermissions {
        identity: identity.clone(),
        workspace: MetastorePermissionSource::new(backend.clone()),
        disable_after: Mutex::new(None),
    });
    let mut config = production_rs256_config(STORAGE_ROOT);
    config.unity_catalog.activity_tables =
        serde_json::from_value(json!({(format!("{TENANT}/{WORKSPACE}")): fixture.table_id}))
            .unwrap();
    let router = ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router_with_catalog_permissions(permissions.clone());
    let recorder_jwt = table_read_rs256_jwt(TENANT, WORKSPACE, RECORDER);
    let event = || {
        json!({
            "schemaVersion": 1, "sourceEventId": Uuid::now_v7(),
            "occurredAtMs": 1_800_000_000_000_i64,
            "fields": {
                "stage": "admission", "outcome": "admitted", "surface_id": "example",
                "release_id": null, "operation_id": "record_event"
            }
        })
    };
    let batch = || json!({"events": [event(), event()]});
    let (status, committed) = post_json(&router, BATCH, &recorder_jwt, batch()).await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    for member in committed["results"].as_array().unwrap() {
        assert_eq!(member["commitVersion"], 1, "{member}");
    }

    let ledger = MetastoreLedger::new(fixture.storage.clone()).unwrap();
    let grant_cut = ledger.latest_watermark().await.unwrap();
    // Disable just after the second member's preparation check returns the old cut.
    *permissions.disable_after.lock().unwrap() = Some((4, recorder.principal_id));
    let (status, denied) = post_json(&router, BATCH, &recorder_jwt, batch()).await;
    assert_ne!(identity.current_token().await.unwrap(), cut);
    assert_eq!(status, StatusCode::OK, "{denied}");
    let results = denied["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    for member in results {
        assert_eq!(member["status"], 403, "{member}");
        assert!(member.get("commitVersion").is_none(), "{member}");
    }

    let coordinator =
        DeltaCommitCoordinator::new(fixture.storage, Uuid::parse_str(&fixture.table_id).unwrap());
    assert_eq!(coordinator.finalized_version().await.unwrap(), 1);
    assert_eq!(ledger.latest_watermark().await.unwrap(), grant_cut);
}

fn tenant_read_router(
    backend: Arc<dyn StorageBackend>,
    permissions: Arc<TenantIdentityPermissions>,
    table: &str,
) -> axum::Router {
    let mut config = production_rs256_config(STORAGE_ROOT);
    config.governed_catalog_read = Some(arco_uc::GovernedCatalogReadConfig {
        tenant_id: TENANT.into(),
        workspace_id: WORKSPACE.into(),
        table_ids: vec![table.into()],
        delta_preview_table_ids: Vec::new(),
    });
    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router_with_catalog_permissions(permissions)
}
