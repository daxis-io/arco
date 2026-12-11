//! Historical Parquet fixtures at the worker's native Delta append admission boundary.

use std::sync::Arc;

use arco_core::storage::MemoryBackend;
use arco_core::{DeltaPaths, ScopedStorage};
use arco_delta::DeltaCommitCoordinator;
use arco_uc::error::UnityCatalogError;
use arco_uc::routes::table_reads::validate_native_delta_append;
use bytes::Bytes;
use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn delta_long_accepts_duration_hint_only_on_compatible_parquet()
-> Result<(), Box<dyn std::error::Error>> {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")?;
    let table_id = Uuid::now_v7();
    let paths = DeltaPaths::legacy(table_id);
    let coordinator = DeltaCommitCoordinator::with_paths(storage.clone(), paths.clone());
    let schema = json!({"type": "struct", "fields": [
        {"name": "amount", "type": "long", "nullable": true, "metadata": {}}
    ]});
    let protocol = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}});
    let metadata = json!({"metaData": {
        "id": table_id, "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.to_string(), "partitionColumns": [], "configuration": {}
    }});
    coordinator
        .commit_owner_append(
            &Uuid::now_v7().to_string(),
            format!("{protocol}\n{metadata}\n").into(),
            Utc::now(),
        )
        .await?;

    let admit = |bytes| {
        validate_native_delta_append(&coordinator, &storage, &paths, 0, "part.parquet", bytes)
    };
    let duration = Bytes::from_static(include_bytes!("fixtures/delta-long/duration-us.parquet"));
    let timestamp = Bytes::from_static(include_bytes!("fixtures/delta-long/timestamp-us.parquet"));
    admit(&duration).await?;
    assert!(
        matches!(admit(&timestamp).await, Err(UnityCatalogError::BadRequest { message }) if message == "native_delta_parquet_schema_mismatch")
    );
    Ok(())
}
