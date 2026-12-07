//! Compiled as a separate example against the pinned writer's development dependencies.
use anyhow::{Context, Result, ensure};
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::parquet_util::NamespaceRecord;
use arco_catalog::{
    ArcoStateReader, CatalogDdlEvent, CatalogProjectionMaterializer, CatalogProjectionNotifier,
    CatalogReader, ControlCatalogAuthority, ControlMvpStateStore, ProjectionIntentV1, ScanRequest,
    StateScope, Tier1Writer, WriteOptions,
};
use arco_core::{CatalogDomain, CatalogPaths, ScopedStorage};
use serde_json::json;
use std::time::Duration;

// Leave this committed intent pending for the separately launched projection worker.
struct OfflineWake;

impl CatalogProjectionNotifier for OfflineWake {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

async fn grant_delta_fixture_access(storage: &ScopedStorage, table_id: &str) -> Result<()> {
    use arco_catalog::metastore::events::{
        GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind,
        PrincipalRecord,
    };
    use arco_catalog::metastore::ledger::MetastoreLedger;
    let owner = "fixture-owner";
    let peer = "fixture-peer";
    arco_test_utils::seed_table_owner(storage, table_id, owner).await;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = arco_core::ControlPlaneScope::workspace_alias("acme", "analytics")?;
    let start = ledger
        .latest_watermark()
        .await?
        .context("fixture owner missing")?
        .sequence
        + 1;
    let now = chrono::Utc::now().timestamp_millis();
    let principal = PrincipalRecord {
        principal_id: peer.into(),
        name: peer.into(),
        principal_kind: PrincipalKind::User,
        owner: peer.into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: now,
        properties: std::collections::BTreeMap::new(),
    };
    let grant = GrantRecord {
        grant_id: "qualify-modify".into(),
        object_id: table_id.into(),
        object_type: "TABLE".into(),
        principal_id: peer.into(),
        privilege: "MODIFY".into(),
        owner: owner.into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: now,
        properties: std::collections::BTreeMap::new(),
        identity_cut: None,
    };
    for (sequence, mutation) in (start..).zip([
        MetastoreMutation::PrincipalUpserted(principal),
        MetastoreMutation::GrantUpserted(grant),
    ]) {
        ledger
            .append_event(&MetastoreEvent::new_scoped(
                &scope,
                format!("qualification-{sequence}"),
                sequence,
                mutation,
            ))
            .await?;
    }
    Ok(())
}

async fn inspect_control(storage: ScopedStorage) -> Result<serde_json::Value> {
    let scope = StateScope::new("acme", "analytics", "catalog");
    let authority = ControlCatalogAuthority::new(storage.clone(), scope.clone())?;
    let table = authority
        .get_table("default", "sales", "orders")
        .await?
        .context("missing table")?;
    let namespace = authority
        .get_schema("default", "sales")
        .await?
        .context("missing namespace")?;
    let store = ControlMvpStateStore::new(storage.clone(), scope)?;
    // The catalog domain's object and idempotency key tags at the pinned writer revision.
    let mut rows = Vec::new();
    for tag in [1, 3] {
        let page = store.scan(ScanRequest::new([tag])).await?;
        ensure!(
            page.continuation().is_none(),
            "fixture exceeded one scan page"
        );
        for entry in page.entries() {
            rows.push(serde_json::from_slice::<serde_json::Value>(
                entry.value().bytes(),
            )?);
        }
    }
    let projection = CatalogProjectionMaterializer::new(storage.clone())?
        .status()
        .await?;
    let mut projected_owner = None;
    let mut projected_table_owner = None;
    if let Some(path) = projection
        .as_ref()
        .and_then(|status| status.artifact_manifest_path())
    {
        let dir = path
            .strip_suffix("manifest.json")
            .context("projection manifest path")?;
        let bytes = storage.get_raw(&format!("{dir}tables.parquet")).await?;
        projected_table_owner = arco_catalog::parquet_util::read_tables(&bytes)?
            .into_iter()
            .find(|row| row.id == table.id)
            .and_then(|row| row.owner_principal_id);
        let bytes = storage.get_raw(&format!("{dir}catalogs.parquet")).await?;
        projected_owner = arco_catalog::parquet_util::read_catalogs(&bytes)?
            .into_iter()
            .find(|row| row.name == "pending")
            .and_then(|row| row.owner_principal_id);
    }
    Ok(
        json!({"id":table.id, "description":table.description, "table_owner":table.owner_principal_id,
              "namespace_owner":namespace.owner_principal_id, "rows":rows,
              "projection":projection, "projection_owner":projected_owner, "projected_table_owner":projected_table_owner}),
    )
}

async fn stage_projection(writer: &Tier1Writer) -> Result<()> {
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
    guard.release().await?;
    serde_json::to_writer(std::io::stdout().lock(), &path)?;
    Ok(())
}

async fn project(writer: &Tier1Writer, path: &str) -> Result<()> {
    // The old process alone folds the copied event and publishes the successor manifest.
    let guard = writer.acquire_lock(Duration::from_secs(90), 1).await?;
    let response = reqwest::Client::new().post("http://127.0.0.1:18081/internal/sync-compact")
        .timeout(Duration::from_secs(45))
        .bearer_auth(std::env::var("ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN")?)
        .json(&json!({"domain":"catalog","event_paths":[path],"fencing_token":guard.fencing_token().sequence()}))
        .send().await?;
    let status = response.status().as_u16();
    let body: serde_json::Value = response.json().await?;
    guard.release().await?;
    serde_json::to_writer(
        std::io::stdout().lock(),
        &json!({"status":status, "body":body}),
    )?;
    Ok(())
}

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
        Some("delta-access") => {
            grant_delta_fixture_access(&storage, &std::env::args().nth(2).context("table ID")?)
                .await?;
        }
        Some("control-pending") => {
            let scope = StateScope::new("acme", "analytics", "catalog");
            let authority = ControlCatalogAuthority::new(storage, scope)?
                .with_projection_notifier(std::sync::Arc::new(OfflineWake));
            let caller = arco_catalog::authz::ownership::workspace_request_caller(
                "acme",
                "analytics",
                Some("fixture-owner"),
                "qualification",
            )
            .context("caller")?;
            authority
                .create_catalog("pending", None, WriteOptions::default().with_caller(caller))
                .await?;
        }
        Some("inspect-control") => {
            let observation = inspect_control(storage).await?;
            serde_json::to_writer(std::io::stdout().lock(), &observation)?;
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
            let projected = reader
                .get_namespace("projected")
                .await?
                .and_then(|ns| ns.owner_principal_id);
            serde_json::to_writer(
                std::io::stdout().lock(),
                &json!({
                    "id": table.id, "description": table.description,
                    "table_owner": table.owner_principal_id, "namespace_owner": namespace.owner_principal_id,
                    "snapshot": manifest.catalog.snapshot_version,
                    "projection_owner": projected,
                }),
            )?;
        }
        Some("stage-projection") => stage_projection(&writer).await?,
        Some("project") => {
            project(&writer, &std::env::args().nth(2).context("event path")?).await?;
        }
        _ => anyhow::bail!("unknown release-zero fixture command"),
    }
    Ok(())
}
