//! Serves the normal native API for the opt-in, numeric-loopback 9001 proof.

use std::io::{self, Write};
use std::sync::Arc;

use arco_api::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_api::server::Server;
use arco_storage_s3::S3StorageBackend;
use tokio::net::TcpListener;

#[allow(
    dead_code,
    unexpected_cfgs,
    clippy::redundant_pub_crate,
    reason = "reuse the S3 example crate root as a private module here"
)]
#[path = "../../arco-storage-s3/examples/moraine_one_put.rs"]
mod loopback;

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
    let router = server.test_router_with_inline_catalog_fixture(Arc::new(
        loopback::inline::rolling::Rolling::native_retry(workspace.clone(), durable),
    ));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    writeln!(io::stdout(), "{}", listener.local_addr()?.port())?;
    axum::serve(listener, router).await?;
    Ok(())
}
