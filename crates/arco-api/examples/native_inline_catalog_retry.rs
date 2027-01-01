//! Serves the normal native API for the opt-in, numeric-loopback 9001 proof.

use std::io::{self, Write};
use std::sync::Arc;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_api::server::Server;
use arco_catalog::authz::compiler::{CompiledPermissionRow, CompiledPermissionSet};
use arco_catalog::authz::privileges::Privilege;
use arco_core::ControlPlaneScope;
use arco_storage_s3::S3StorageBackend;
use arco_uc::permissions::CompiledPermissionSource;
use tokio::net::TcpListener;

#[allow(
    dead_code,
    unexpected_cfgs,
    clippy::redundant_pub_crate,
    reason = "reuse the S3 example crate root as a private module here"
)]
#[path = "../../arco-storage-s3/examples/moraine_one_put.rs"]
mod loopback;

/// Both callers of the proof administer the metastore. The grants are held in
/// memory, so the recorded storage requests are those of the catalog alone.
struct Callers;

#[async_trait::async_trait]
impl CompiledPermissionSource for Callers {
    async fn compiled_permissions(
        &self,
        tenant: &str,
        workspace: &str,
    ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
        let scope = ControlPlaneScope::workspace_alias(tenant, workspace)?;
        let rows = ["catalog-owner", "other-owner"].map(|caller| CompiledPermissionRow {
            principal_id: caller.into(),
            object_id: scope.metastore_id().into(),
            object_type: "METASTORE".into(),
            privilege: Privilege::Manage,
            source: "grant".into(),
            source_grant_id: None,
            source_principal_id: caller.into(),
            source_object_id: scope.metastore_id().into(),
            inheritance_path: scope.metastore_id().into(),
            grant_option: false,
            group_snapshot_version: "none".into(),
        });
        Ok(Arc::new(CompiledPermissionSet::new(
            "proof",
            "none",
            true,
            rows.into(),
        )))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> loopback::Result<()> {
    loopback::require_loopback()?;
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [command, workspace] = args.as_slice() else {
        return Err(
            "usage: native_inline_catalog_retry serve|serve-durable-rejection WORKSPACE".into(),
        );
    };
    let durable = match command.as_str() {
        "serve" => false,
        "serve-durable-rejection" => true,
        _ => return Err("expected serve or serve-durable-rejection".into()),
    };
    if !workspace.starts_with("inline-proof-rolling-native-") {
        return Err("dedicated native rolling workspace required".into());
    }
    if durable {
        object_store::QUALIFICATION_SIMULATED_CONDITIONAL_CONFLICT
            .set(())
            .map_err(|()| "duplicate loopback conflict setting")?;
    }
    let mut config = Config {
        debug: false,
        catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
            tenant_id: loopback::TENANT.to_string(),
            workspace_id: workspace.clone(),
        }),
        catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )),
        ..Config::default()
    };
    config.jwt.hs256_secret = Some("moraine-native-loopback-jwt-secret".into());
    let server =
        Server::with_storage_backend(config, Arc::new(S3StorageBackend::new(loopback::BUCKET)?));
    let router = server.test_router_with_inline_catalog_fixture(
        Arc::new(loopback::inline::rolling::Rolling::native_retry(
            workspace.clone(),
            durable,
        )),
        Arc::new(Callers),
    );
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    writeln!(io::stdout(), "{}", listener.local_addr()?.port())?;
    axum::serve(listener, router).await?;
    Ok(())
}
