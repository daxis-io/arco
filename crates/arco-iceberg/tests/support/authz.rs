use std::sync::Arc;

use arco_catalog::authz::compiler::{
    CompiledPermissionRow, CompiledPermissionSet, PermissionCompileInput, SecurableObject,
    compile_permissions,
};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::identity::memberships::IdentitySnapshot;
use arco_catalog::metastore::events::{LifecycleState, PrincipalKind, PrincipalRecord};
use arco_catalog::metastore::replay::MetastoreState;
use arco_catalog::{CatalogAuthority, Tier1Compactor};
use arco_iceberg::context::IcebergRequestContext;
use arco_iceberg::{IcebergState, iceberg_router};
use axum::Router;
use axum::extract::Request;
use axum::middleware::{Next, from_fn};
use axum::response::Response;

pub const PRINCIPAL: &str = "iceberg-fixture";

pub fn owned(object_id: impl Into<String>, object_type: &str) -> SecurableObject {
    SecurableObject::new(object_id, object_type, None, PRINCIPAL)
}

pub fn compile(securables: &[SecurableObject]) -> Arc<CompiledPermissionSet> {
    let mut metastore = MetastoreState::empty();
    metastore.principals.insert(
        PRINCIPAL.to_string(),
        PrincipalRecord {
            principal_id: PRINCIPAL.to_string(),
            name: PRINCIPAL.to_string(),
            principal_kind: PrincipalKind::User,
            lifecycle_state: LifecycleState::Active,
            owner: PRINCIPAL.to_string(),
            properties: std::collections::BTreeMap::new(),
            updated_at_ms: 0,
        },
    );
    Arc::new(
        compile_permissions(PermissionCompileInput {
            metastore: &metastore,
            identity: &IdentitySnapshot::new("fixture", vec![]),
            securables,
            ledger_watermark: "fixture",
        })
        .expect("compile test grants"),
    )
}

/// Authenticates the fixture principal and gives it ownership of fixture objects.
pub fn authorized_router(state: IcebergState) -> Router {
    iceberg_router(state.clone()).layer(from_fn(move |mut req: Request, next: Next| {
        let state = state.clone();
        async move {
            let mut ctx = context(&req);
            let storage = ctx.scoped_storage(state.storage).expect("fixture storage");
            let catalog = CatalogAuthority::legacy_existing(
                storage.clone(),
                Arc::new(Tier1Compactor::new(storage)),
            );
            let mut objects = vec![owned("default", "CATALOG")];
            for namespace in catalog.list_native_namespaces().await.unwrap_or_default() {
                objects.push(owned(format!("default.{}", namespace.name), "SCHEMA"));
                let tables = catalog
                    .list_native_tables(&namespace.name)
                    .await
                    .expect("fixture tables");
                objects.extend(tables.into_iter().map(|table| owned(table.id, "TABLE")));
            }
            ctx.permissions = Some(compile(&objects));
            req.extensions_mut().insert(ctx);
            next.run(req).await
        }
    }))
}

fn context(req: &Request) -> IcebergRequestContext {
    let header = |name| {
        req.headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    IcebergRequestContext {
        tenant: header("X-Tenant-Id").expect("fixture tenant"),
        workspace: header("X-Workspace-Id").expect("fixture workspace"),
        principal: Some(PRINCIPAL.to_string()),
        permissions: None,
        request_id: header("X-Request-Id").unwrap_or_else(|| ulid::Ulid::new().to_string()),
        idempotency_key: header("Idempotency-Key"),
    }
}

pub async fn call_with_grants(
    router: Router,
    mut req: Request,
    objects: &[SecurableObject],
) -> Response {
    use tower::ServiceExt;
    let mut ctx = context(&req);
    ctx.permissions = Some(compile(objects));
    req.extensions_mut().insert(ctx);
    router.oneshot(req).await.expect("response")
}

pub fn grant(req: &mut Request, object_id: &str, object_type: &str, privilege: Privilege) {
    let mut ctx = context(req);
    ctx.permissions = Some(Arc::new(CompiledPermissionSet::new(
        "fixture",
        "fixture",
        true,
        vec![CompiledPermissionRow {
            principal_id: PRINCIPAL.to_string(),
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            privilege,
            source: "grant".to_string(),
            source_grant_id: Some("fixture-grant".to_string()),
            source_principal_id: PRINCIPAL.to_string(),
            source_object_id: object_id.to_string(),
            inheritance_path: object_id.to_string(),
            grant_option: false,
            group_snapshot_version: "fixture".to_string(),
        }],
    )));
    req.extensions_mut().insert(ctx);
}
