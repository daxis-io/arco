//! Native table pages must resolve table records and their columns at the same cut.

use super::*;
use arco_catalog::{
    CatalogAuthority, CatalogProjectionNotifier, ColumnDefinition, ControlCatalogAuthority,
    ProjectionIntentV1, RegisterTableInSchemaRequest, StateScope, Tier1Compactor, WriteOptions,
};

const TABLES: &str = "/api/v1/namespaces/records/tables";

#[path = "catalog_table_page_cost.rs"]
mod cost;

struct QuietProjection;

impl CatalogProjectionNotifier for QuietProjection {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

async fn fixture(
    backend: Arc<CacheReadBackend>,
    control: bool,
) -> Result<(Router, CatalogAuthority)> {
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    let (config, writer) = if control {
        let writer =
            ControlCatalogAuthority::new(storage, StateScope::new(TENANT, WORKSPACE, "catalog"))?
                .with_projection_notifier(Arc::new(QuietProjection));
        (
            pilot_config(),
            CatalogAuthority::ControlV1(Box::new(writer)),
        )
    } else {
        let config = Config {
            debug: true,
            ..Config::default()
        };
        let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
        (config, CatalogAuthority::legacy(storage, compactor).await?)
    };
    if writer.get_catalog("default").await?.is_none() {
        writer
            .create_catalog_with_metadata("default", None, None, None, WriteOptions::default())
            .await?;
    }
    writer
        .create_schema_with_metadata(
            "default",
            "records",
            None,
            None,
            None,
            WriteOptions::default(),
        )
        .await?;
    Ok((
        Server::with_storage_backend(config, backend).test_router(),
        writer,
    ))
}

async fn register(
    writer: &CatalogAuthority,
    table: &str,
    column: &str,
) -> Result<arco_catalog::writer::Table> {
    Ok(writer
        .register_table(
            "default",
            "records",
            RegisterTableInSchemaRequest {
                name: table.into(),
                description: None,
                format: Some("parquet".into()),
                location: Some(format!("warehouse/{table}")),
                table_type: None,
                properties: None,
                columns: vec![ColumnDefinition {
                    name: column.into(),
                    data_type: "BIGINT".into(),
                    is_nullable: false,
                    ordinal: 0,
                    description: None,
                }],
            },
            WriteOptions::default(),
        )
        .await?)
}

async fn read_page(router: &Router, query: &str) -> Result<Value> {
    let (status, body) = call(
        router.clone(),
        Method::GET,
        &format!("{TABLES}?{query}"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    Ok(serde_json::from_slice(&body)?)
}

async fn warm_control_page() -> Result<(Arc<CacheReadBackend>, Router, Value)> {
    let backend = Arc::new(CacheReadBackend::default());
    let (router, writer) = fixture(backend.clone(), true).await?;
    for table in ["alpha", "beta", "delta", "orders"] {
        register(&writer, table, "record_id").await?;
    }
    let page = read_page(&router, "limit=4").await?;
    assert_eq!(page["tables"].as_array().context("tables array")?.len(), 4);
    Ok((backend, router, page))
}

fn metadata_kind(path: &str) -> Option<&'static str> {
    if path.contains("/transactions/") {
        Some("transaction")
    } else if path.contains("/indexes/") {
        Some("index")
    } else if path.contains("/segments/") {
        Some("segment")
    } else {
        None
    }
}

#[tokio::test]
async fn control_native_page_reuses_metadata_version_probes() -> Result<()> {
    let (backend, router, original) = warm_control_page().await?;
    backend.start_trace();
    let page = read_page(&router, "limit=4").await?;
    let trace = backend.finish_trace();
    assert_eq!(page["tables"], original["tables"]);
    for kind in ["transaction", "index", "segment"] {
        let reads = trace
            .iter()
            .filter(|((method, path), _)| *method == "head" && metadata_kind(path) == Some(kind))
            .map(|(_, calls)| *calls)
            .collect::<Vec<_>>();
        assert!(!reads.is_empty(), "fixture must read {kind} metadata");
        assert!(
            reads.iter().all(|count| *count <= 2),
            "repeated {kind} HEADs {reads:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn control_native_page_rejects_mid_read_metadata_changes() -> Result<()> {
    for (kind, remove) in [("transaction", true), ("index", false), ("segment", false)] {
        let (backend, router, _) = warm_control_page().await?;
        backend.start_trace();
        read_page(&router, "limit=4").await?;
        let trace = backend.finish_trace();
        let path = trace
            .iter()
            .find(|((method, path), calls)| {
                *method == "head" && metadata_kind(path) == Some(kind) && **calls > 1
            })
            .map(|((_, path), _)| path.clone())
            .context("reused page metadata")?;
        let replacement = if remove {
            None
        } else {
            let mut bytes = backend.inner.get(&path).await?.to_vec();
            *bytes.first_mut().context("nonempty metadata")? ^= 1;
            Some(Bytes::from(bytes))
        };
        *backend.after_head.lock().expect("head mutation lock") = Some((path, replacement));
        let (status, body) = call(router, Method::GET, &format!("{TABLES}?limit=4"), None).await?;
        assert!(
            backend
                .after_head
                .lock()
                .expect("head mutation lock")
                .is_none()
        );
        assert!(
            status.is_client_error() || status.is_server_error(),
            "served changed {kind} metadata: {}",
            String::from_utf8_lossy(&body)
        );
    }
    Ok(())
}

#[tokio::test]
async fn control_native_cursor_pins_columns_across_table_replacement() -> Result<()> {
    let backend = Arc::new(CacheReadBackend::default());
    let (router, writer) = fixture(backend.clone(), true).await?;
    register(&writer, "alpha", "alpha_id").await?;
    let original = register(&writer, "orders", "old_order_id").await?;
    let before = backend.pointers.load(Ordering::Relaxed);
    let first = read_page(&router, "limit=1").await?;
    let initial_pointers = backend.pointers.load(Ordering::Relaxed) - before;
    assert_eq!(first["tables"][0]["name"], "alpha");
    assert_eq!(first["tables"][0]["columns"][0]["name"], "alpha_id");
    let cursor = first["next_cursor"].as_str().context("first page cursor")?;

    writer
        .drop_table("default", "records", "orders", WriteOptions::default())
        .await?;
    let replacement = register(&writer, "orders", "new_order_id").await?;
    assert_ne!(original.id, replacement.id);

    let before = backend.pointers.load(Ordering::Relaxed);
    let continued = read_page(&router, &format!("limit=1&cursor={cursor}")).await?;
    assert_eq!(continued["tables"][0]["id"], original.id);
    assert_eq!(continued["tables"][0]["columns"][0]["name"], "old_order_id");
    // A full retained page can conservatively return a cursor for an empty follow-up.
    if let Some(cursor) = continued["next_cursor"].as_str() {
        let tail = read_page(&router, &format!("limit=1&cursor={cursor}")).await?;
        assert_eq!(tail["tables"], json!([]));
        assert!(tail["next_cursor"].is_null());
    }
    let continued_pointers = backend.pointers.load(Ordering::Relaxed) - before;
    assert_eq!(
        initial_pointers, 1,
        "first page must select one catalog cut"
    );
    assert_eq!(
        continued_pointers, 0,
        "continuation must use the retained cut"
    );

    let current = read_page(&router, "limit=2").await?;
    assert_eq!(current["tables"][1]["id"], replacement.id);
    assert_eq!(current["tables"][1]["columns"][0]["name"], "new_order_id");
    Ok(())
}

#[tokio::test]
async fn legacy_native_page_hydrates_columns_with_existing_cursor() -> Result<()> {
    let backend = Arc::new(CacheReadBackend::default());
    let (router, writer) = fixture(backend.clone(), false).await?;
    register(&writer, "alpha", "alpha_id").await?;
    let orders = register(&writer, "orders", "order_id").await?;
    let previous_cursor = URL_SAFE_NO_PAD.encode(br#"{"key":"alpha"}"#);
    let first = read_page(&router, "limit=1").await?;
    assert_eq!(first["next_cursor"], previous_cursor);

    let before = backend.pointers.load(Ordering::Relaxed);
    let page = read_page(&router, &format!("limit=1&cursor={previous_cursor}")).await?;
    assert_eq!(page["tables"][0]["id"], orders.id);
    assert_eq!(page["tables"][0]["columns"][0]["name"], "order_id");
    assert!(page["next_cursor"].is_null());
    assert_eq!(backend.pointers.load(Ordering::Relaxed) - before, 1);
    Ok(())
}
