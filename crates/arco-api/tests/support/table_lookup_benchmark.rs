//! In-process UC GET measurements. Point `ARCO_LOOKUP_FIXTURE` at the same file
//! in both builds. The first run creates it using real format-9 mutations.

#![allow(
    clippy::print_stdout,
    reason = "the benchmark emits per-request receipts"
)]

use super::*;
use arco_catalog::{
    CatalogProjectionNotifier, ColumnDefinition, ControlCatalogAuthority, ProjectionIntentV1,
    RegisterTableInSchemaRequest, StateScope, WriteOptions,
};
use arco_core::storage::WritePrecondition;
use arco_test_utils::{StorageOp, TracingMemoryBackend};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

struct Quiet;
impl CatalogProjectionNotifier for Quiet {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

async fn seed() -> Result<Vec<u8>> {
    let backend = Arc::new(MemoryBackend::new());
    let writer = ControlCatalogAuthority::new(
        ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?,
        StateScope::new(TENANT, WORKSPACE, "catalog"),
    )?
    .with_projection_notifier(Arc::new(Quiet));
    writer
        .create_catalog("default", None, WriteOptions::default())
        .await?;
    writer
        .create_schema("default", "sales", None, WriteOptions::default())
        .await?;
    for name in ["old", "unchanged"] {
        writer
            .register_table_in_schema(
                "default",
                "sales",
                RegisterTableInSchemaRequest {
                    name: name.into(),
                    description: Some(name.into()),
                    location: Some(format!("s3://fixture/{name}")),
                    format: Some("delta".into()),
                    table_type: Some("EXTERNAL".into()),
                    properties: None,
                    columns: vec![ColumnDefinition {
                        name: format!("{name}_id"),
                        data_type: "BIGINT".into(),
                        ordinal: 0,
                        is_nullable: false,
                        description: None,
                    }],
                },
                WriteOptions::default(),
            )
            .await?;
    }
    writer
        .rename_table("default", "sales", "old", "new", WriteOptions::default())
        .await?;
    let mut objects = BTreeMap::new();
    for object in backend.list("").await? {
        objects.insert(
            object.path.clone(),
            URL_SAFE_NO_PAD.encode(backend.get(&object.path).await?),
        );
    }
    Ok(serde_json::to_vec(&objects)?)
}

async fn fixture(path: &Path) -> Result<Arc<TracingMemoryBackend>> {
    if !path.try_exists()? {
        let bytes = Box::pin(seed()).await?;
        std::fs::File::create_new(path)?.write_all(&bytes)?;
    }
    let bytes = std::fs::read(path)?;
    let objects: BTreeMap<String, String> = serde_json::from_slice(&bytes)?;
    println!(
        "fixture_sha256={:x} objects={}",
        <sha2::Sha256 as sha2::Digest>::digest(&bytes),
        objects.len()
    );
    let backend = Arc::new(TracingMemoryBackend::new());
    for (key, data) in objects {
        backend
            .put(
                &key,
                URL_SAFE_NO_PAD.decode(data)?.into(),
                WritePrecondition::DoesNotExist,
            )
            .await?;
    }
    Ok(backend)
}

async fn sample(
    router: &Router,
    backend: &TracingMemoryBackend,
    name: &str,
    phase: &str,
    round: usize,
) -> Result<()> {
    let full = format!("default.sales.{name}");
    let req = request(
        Method::GET,
        &format!("/api/2.1/unity-catalog/tables/{full}"),
        None,
    )?;
    backend.clear_operations();
    let start = Instant::now();
    let (status, headers, bytes) = call_request(router.clone(), req).await?;
    let elapsed = start.elapsed().as_nanos();
    assert_no_internal_state_token(&headers, &bytes);
    let body: Value = serde_json::from_slice(&bytes)?;
    if matches!(name, "new" | "unchanged") {
        let source = if name == "new" { "old" } else { name };
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({
                "name":name, "full_name": full, "catalog_name":"default", "schema_name":"sales",
                "table_type":"EXTERNAL", "data_source_format":"DELTA", "storage_location":format!("s3://fixture/{source}"),
                "comment":source, "properties":null, "columns":[{"name":format!("{source}_id"), "position":0,
                "type_text":"BIGINT", "type_name":"BIGINT", "nullable":false}]
            })
        );
    } else {
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            body,
            json!({"error":{"error_code":"NOT_FOUND","message":format!("table not found: {full}")}})
        );
    }
    let (mut head, mut get, mut range) = (0, 0, 0);
    for op in backend.operations() {
        match op {
            StorageOp::Get { .. } => get += 1,
            StorageOp::GetRange { .. } => range += 1,
            StorageOp::Head { .. } => head += 1,
            other => anyhow::bail!("unexpected read operation {other:?}"),
        }
    }
    println!(
        "sample,{phase},{round},{name},{},{elapsed},{head},{get},{range}",
        status.as_u16()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "matched HTTP benchmark; ARCO_LOOKUP_FIXTURE selects the reusable format-9 seed"]
async fn matched_uc_table_lookup() -> Result<()> {
    let path = std::env::var_os("ARCO_LOOKUP_FIXTURE").context("set ARCO_LOOKUP_FIXTURE")?;
    let backend = fixture(Path::new(&path)).await?;
    let mut config = pilot_config();
    config.unity_catalog.enabled = true;
    config.rate_limit.burst_size = 256;
    let router = || Server::with_storage_backend(config.clone(), backend.clone()).test_router();
    let warm = router();
    let names = ["old", "new", "unchanged", "missing"];
    for name in names {
        sample(&warm, &backend, name, "prime", 0).await?;
    }
    for round in 0..32 {
        for name in names {
            sample(&router(), &backend, name, "first", round).await?;
            sample(&warm, &backend, name, "warm", round).await?;
        }
    }
    Ok(())
}
