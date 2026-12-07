//! Compiled as a separate example against the pinned writer's development dependencies.
use anyhow::{Context, Result, ensure};
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::parquet_util::NamespaceRecord;
use arco_catalog::{CatalogDdlEvent, CatalogReader, Tier1Writer};
use arco_core::{CatalogDomain, CatalogPaths, ScopedStorage};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let bucket = std::env::var("ARCO_STORAGE_BUCKET")?;
    ensure!(bucket.starts_with("s3://r0-"));
    ensure!(std::env::var("AWS_ENDPOINT")? == "http://127.0.0.1:9000");
    let storage = ScopedStorage::new(arco_storage::from_bucket(&bucket)?, "acme", "analytics")?;
    let writer = Tier1Writer::new(storage.clone());
    let reader = CatalogReader::new(storage.clone());
    match std::env::args().nth(1).as_deref() {
        Some("marker") => {
            let marker = FormatCapabilityMarkerV1::new(
                storage.scope(),
                MarkerAttestation {
                    attested_by: "emulator".into(),
                    drain_attestation: "empty isolated bucket".into(),
                    attested_at_ms: chrono::Utc::now().timestamp_millis(),
                },
            )?;
            publish_format_marker(&storage, &marker).await?;
        }
        Some("inspect") => {
            let table = reader
                .get_table("sales", "orders")
                .await?
                .context("missing table")?;
            let namespace = reader
                .get_namespace("sales")
                .await?
                .context("missing namespace")?;
            let manifest = writer.read_manifest().await?;
            println!(
                "{}",
                json!({
                    "id": table.id, "description": table.description,
                    "table_owner": table.owner_principal_id, "namespace_owner": namespace.owner_principal_id,
                    "snapshot": manifest.catalog.snapshot_version,
                    "projection_owner": reader.get_namespace("projected").await?.and_then(|ns| ns.owner_principal_id),
                })
            );
        }
        Some("project") => {
            // The old process alone folds the event and publishes the successor manifest.
            let guard = writer.acquire_lock(Duration::from_secs(90), 1).await?;
            let now = chrono::Utc::now().timestamp_millis();
            let event = CatalogDdlEvent::NamespaceCreated {
                namespace: NamespaceRecord {
                    id: "01941234-5678-7def-8abc-123456789012".into(),
                    catalog_id: None,
                    name: "projected".into(),
                    description: None,
                    storage_root: None,
                    properties_json: None,
                    created_at: now,
                    updated_at: now,
                    owner_principal_id: Some("fixture-owner".into()),
                },
            };
            let id = writer
                .append_ledger_event(&guard, CatalogDomain::Catalog, &event, "qualification")
                .await?;
            let path = CatalogPaths::ledger_event(CatalogDomain::Catalog, &id.to_string());
            let response = reqwest::Client::new().post("http://127.0.0.1:18081/internal/sync-compact")
                .timeout(Duration::from_secs(45))
                .bearer_auth(std::env::var("ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN")?)
                .json(&json!({"domain":"catalog","event_paths":[path],"fencing_token":guard.fencing_token().sequence()}))
                .send().await?;
            let status = response.status().as_u16();
            let body: serde_json::Value = response.json().await?;
            guard.release().await?;
            println!("{}", json!({"status":status, "body":body}));
        }
        _ => anyhow::bail!("expected marker, inspect or project"),
    }
    Ok(())
}
