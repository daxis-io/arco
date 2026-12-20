//! Proof-only seed for the packaged Logfood gate.
//!
//! Provisions the synthetic Activity and Usage tables and distinct principals through the same
//! metastore helpers as the in-process Usage gate, then writes the bindings, principal tokens,
//! and Parquet fixtures that the packaged binaries and the test-only worker consume. It adds no
//! product route and performs no live-data access.

#![allow(clippy::indexing_slicing, reason = "Fixture JSON paths are fixed")]

use super::*;
use arco_flow::orchestration::compactor::MicroCompactor;
use std::path::PathBuf;

const HOUR: i64 = 1_800_000_000_000;
const PUBLISHER: &str = "usage_publisher";
const USAGE_READER: &str = "usage_reader";
const RECORDER: &str = "activity_recorder";
const STRANGER: &str = "usage_stranger";
const TRANSFORM: &str = "95b6a9fab555dc8e0d535249da21f2083a5b746a3c16aab58b4db4540dece521";

/// Seeds the fresh bucket and writes `seed-manifest.json` plus Parquet fixtures to the directory.
#[tokio::test]
#[ignore = "packaged Logfood seed: requires a fresh loopback MinIO bucket and ARCO_LOGFOOD_SEED_DIR"]
async fn packaged_logfood_seed() {
    let root = std::env::var("ARCO_DELTA_PROOF_BUCKET").expect("a fresh loopback MinIO bucket");
    let dir = PathBuf::from(std::env::var_os("ARCO_LOGFOOD_SEED_DIR").expect("seed directory"));
    let backend = arco_storage::from_bucket(&root).unwrap();
    let activity =
        event_streams::seed_activity_table(backend.clone(), &root, WORKSPACE, RECORDER).await;
    MicroCompactor::provision_workspace(&activity.storage)
        .await
        .expect("provision packaged Logfood fixture");
    let usage_table_id = seed_usage_table(&activity.storage).await;
    // Fixtures for the two pins the driver creates: source version 2 (two executions) and the
    // late-Activity replacement at version 3 (three executions), both in the same hour.
    std::fs::write(
        dir.join("fixture-v2.parquet"),
        usage_parquet_fixture(HOUR, 2, "revenue", 2),
    )
    .unwrap();
    std::fs::write(
        dir.join("fixture-v3.parquet"),
        usage_parquet_fixture(HOUR, 3, "revenue", 3),
    )
    .unwrap();
    let manifest = json!({
        "tenant": TENANT,
        "workspace": WORKSPACE,
        "activityTableId": activity.table_id,
        "usageTableId": usage_table_id,
        "activityTableBindings": {format!("{TENANT}/{WORKSPACE}"): activity.table_id},
        "usageBindings": [{"tenant": TENANT, "workspace": WORKSPACE,
            "table_id": usage_table_id, "transform_sha256": TRANSFORM}],
        "hourStartMs": HOUR,
        "transformSha256": TRANSFORM,
        "principals": {
            "recorder": RECORDER,
            "reader": READER,
            "publisher": PUBLISHER,
            "usageReader": USAGE_READER,
            "stranger": STRANGER,
        },
        "tokens": {
            "recorder": table_read_rs256_jwt(TENANT, WORKSPACE, RECORDER),
            "reader": table_read_rs256_jwt(TENANT, WORKSPACE, READER),
            "publisher": table_read_rs256_jwt(TENANT, WORKSPACE, PUBLISHER),
            "usageReader": table_read_rs256_jwt(TENANT, WORKSPACE, USAGE_READER),
            "stranger": table_read_rs256_jwt(TENANT, WORKSPACE, STRANGER),
        },
    });
    std::fs::write(
        dir.join("seed-manifest.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
}

const COLUMNS: [(&str, DataType, bool); 11] = [
    ("workspace_id", DataType::Utf8, false),
    ("hour_start_ms", DataType::Int64, false),
    ("surface_id", DataType::Utf8, false),
    ("release_id", DataType::Utf8, true),
    ("source_delta_version", DataType::Int64, false),
    ("admitted", DataType::Int64, false),
    ("admission_denied", DataType::Int64, false),
    ("executed", DataType::Int64, false),
    ("execution_failed", DataType::Int64, false),
    ("delivery_authorized", DataType::Int64, false),
    ("delivery_denied", DataType::Int64, false),
];

async fn seed_usage_table(storage: &ScopedStorage) -> String {
    let writer = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    let columns = COLUMNS
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, kind, nullable))| ColumnDefinition {
            name: name.into(),
            data_type: if kind == DataType::Utf8 {
                "string".into()
            } else {
                "long".into()
            },
            ordinal: i32::try_from(ordinal).unwrap(),
            is_nullable: nullable,
            description: None,
        })
        .collect();
    let table = writer
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "surface_usage_hourly".into(),
                description: None,
                location: None,
                format: Some("delta".into()),
                table_type: Some("MANAGED".into()),
                properties: None,
                columns,
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap();
    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    let seq = next_fixture_sequence(&ledger).await;
    let at = 1_800_000_010_000;
    let grant = |id: &str, principal: &str, privilege: &str| {
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: id.into(),
            object_id: table.id.clone(),
            object_type: "TABLE".into(),
            principal_id: principal.into(),
            privilege: privilege.into(),
            owner: "owner".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: at,
            properties: BTreeMap::new(),
            identity_cut: None,
        })
    };
    let principal = |id: &str| {
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: id.into(),
            name: id.into(),
            principal_kind: PrincipalKind::ServicePrincipal,
            owner: "owner".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: at,
            properties: BTreeMap::new(),
        })
    };
    let records = [
        (
            "usage_table",
            MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
                object_id: table.id.clone(),
                object_type: "TABLE".into(),
                qualified_name: "analytics.surface_usage_hourly".into(),
                owner: "owner".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: at,
                properties: BTreeMap::new(),
            }),
        ),
        ("usage_publisher", principal(PUBLISHER)),
        ("usage_reader", principal(USAGE_READER)),
        (
            "usage_select",
            grant("usage_select", USAGE_READER, "SELECT"),
        ),
        ("usage_modify", grant("usage_modify", PUBLISHER, "MODIFY")),
    ];
    for (offset, (name, record)) in records.into_iter().enumerate() {
        let event = MetastoreEvent::new_scoped(&scope, name, seq + offset as u64, record);
        ledger.append_event(&event).await.unwrap();
    }
    publish_current_metastore_projection(storage, &ProjectionRegistry::default())
        .await
        .unwrap();
    table.id
}

fn usage_parquet_fixture(hour: i64, version: i64, surface: &str, executions: i64) -> Vec<u8> {
    let schema = Arc::new(Schema::new(
        COLUMNS
            .map(|(name, kind, nullable)| Field::new(name, kind, nullable))
            .to_vec(),
    ));
    let str_array = |value: &str| -> ArrayRef { Arc::new(StringArray::from(vec![value])) };
    let int_array = |value| -> ArrayRef { Arc::new(Int64Array::from(vec![value])) };
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            str_array(WORKSPACE),
            int_array(hour),
            str_array(surface),
            str_array("rel_revenue"),
            int_array(version),
            int_array(0),
            int_array(0),
            int_array(executions),
            int_array(0),
            int_array(0),
            int_array(0),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// Stages one synthetic Usage output under the scoped owner-visible object path and writes the
/// readback evidence (object path, verified version, checksum, byte size) as JSON.
#[tokio::test]
#[ignore = "packaged Logfood output writer: requires ARCO_DELTA_PROOF_BUCKET, ARCO_LOGFOOD_RUN_ID, ARCO_LOGFOOD_PARQUET_FILE, ARCO_LOGFOOD_OUTPUT_JSON"]
async fn packaged_logfood_put_output() {
    let root = std::env::var("ARCO_DELTA_PROOF_BUCKET").expect("a loopback MinIO bucket");
    let run_id = std::env::var("ARCO_LOGFOOD_RUN_ID").expect("a run ID");
    assert!(
        !run_id.is_empty()
            && run_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "run ID must be a safe path segment"
    );
    let file =
        PathBuf::from(std::env::var_os("ARCO_LOGFOOD_PARQUET_FILE").expect("a Parquet file"));
    let out = PathBuf::from(std::env::var_os("ARCO_LOGFOOD_OUTPUT_JSON").expect("an output JSON"));
    let data = std::fs::read(&file).expect("read Parquet fixture");
    let backend = arco_storage::from_bucket(&root).unwrap();
    let storage = ScopedStorage::new(backend, TENANT, WORKSPACE).unwrap();
    let path = format!("outputs/usage/{run_id}.parquet");
    storage
        .put_raw(
            &path,
            Bytes::from(data.clone()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("scoped put_raw DoesNotExist");
    // Report only what the store returns: read the staged object back through the scoped
    // storage and take SHA-256, length, and the adapter's opaque version from that read.
    let meta = storage
        .head_raw(&path)
        .await
        .expect("head_raw")
        .expect("object exists after put");
    assert!(
        !meta.version.trim().is_empty(),
        "store returned a blank object version"
    );
    let readback = storage.get_raw(&path).await.expect("scoped read-back");
    let evidence = json!({
        "objectPath": path,
        "readBackSha256": hex::encode(Sha256::digest(&readback)),
        "readBackByteSize": readback.len(),
        "objectVersion": meta.version,
    });
    std::fs::write(&out, serde_json::to_vec_pretty(&evidence).unwrap()).unwrap();
}
