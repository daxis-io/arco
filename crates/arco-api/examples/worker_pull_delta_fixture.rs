//! Seeds a managed Delta table in disposable loopback `MinIO`.

use std::{collections::BTreeMap, error::Error, io::Write, path::Path, sync::Arc};

use arco_catalog::managed_delta::{self, ManagedDeltaAllocation, ManagedDeltaStorage};
use arco_catalog::metastore::events::{
    CatalogObjectRecord, GrantRecord, LifecycleState, ManagedRootRecord, MetastoreEvent,
    MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::projections::ProjectionRegistry;
use arco_catalog::metastore::publish::publish_current_metastore_projection;
use arco_catalog::{
    CatalogReader, CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, Tier1Compactor,
    WriteOptions,
};
use arco_core::{ControlPlaneScope, DeltaPaths, ScopedStorage};
use arco_delta::DeltaCommitCoordinator;
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use chrono::Utc;
use parquet::arrow::ArrowWriter;
use serde_json::json;
use uuid::Uuid;

const BUCKET: &str = "s3://arco-pull-versioned";
const ANALYTICAL_ROOT: &str = "s3://arco-pull-analytical/approved/managed";
const TENANT: &str = "proof";
const WORKSPACE: &str = "wake";
const PRINCIPAL: &str = "worker-pull-proof";
const LEGACY_COLUMNS: [&str; 1] = ["value"];

struct SeededTable {
    id: Uuid,
    columns: &'static [&'static str],
    location: Option<String>,
    root_id: Option<Uuid>,
    analytical: Option<ScopedStorage>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let endpoint = std::env::var("AWS_ENDPOINT")?.parse::<axum::http::Uri>()?;
    if endpoint.scheme_str() != Some("http")
        || endpoint.host() != Some("127.0.0.1")
        || endpoint.port_u16().is_none()
        || std::env::var("AWS_EC2_METADATA_DISABLED")?.as_str() != "true"
    {
        return Err("the fixture requires a disposable loopback MinIO bucket".into());
    }
    let configured_root = std::env::var("ARCO_MANAGED_DELTA_ROOT").ok();
    if configured_root
        .as_deref()
        .is_some_and(|root| root != ANALYTICAL_ROOT)
    {
        return Err("the fixture requires its dedicated analytical MinIO bucket".into());
    }
    let artifact_dir = std::env::args()
        .nth(1)
        .ok_or("fixture directory is required")?;
    let storage = ScopedStorage::new(arco_storage::from_bucket(BUCKET)?, TENANT, WORKSPACE)?;
    let catalog = CatalogWriter::new(storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
    catalog.initialize().await?;
    let table = if let Some(root) = configured_root {
        seed_placement(&storage, &catalog, &root).await?
    } else {
        seed_legacy_table(&storage, &catalog).await?
    };
    let paths = DeltaPaths::legacy(table.id);
    let fields: Vec<_> = table
        .columns
        .iter()
        .map(|name| json!({"name":name,"type":"long","nullable":false,"metadata":{}}))
        .collect();
    let schema = json!({"type":"struct","fields":fields});
    let metadata = json!({"metaData":{
        "id":table.id,"format":{"provider":"parquet","options":{}},
        "schemaString":schema.to_string(),"partitionColumns":[],"configuration":{}
    }});
    let protocol = json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}});
    let initial = Bytes::from(format!("{protocol}\n{metadata}\n"));
    let data = table.analytical.unwrap_or_else(|| storage.clone());
    let version = DeltaCommitCoordinator::with_paths(storage, paths.clone())
        .with_log_storage(data)
        .commit_owner_append(&Uuid::now_v7().to_string(), initial, Utc::now())
        .await?;
    assert_eq!(version.version, 0);
    parquet(
        Path::new(&artifact_dir).join("attempt-a.parquet"),
        table.columns,
        10,
    )?;
    parquet(
        Path::new(&artifact_dir).join("attempt-b.parquet"),
        table.columns,
        20,
    )?;
    let fixture = json!({"tableId":table.id,"tableRoot":paths.table_root(),"seedVersion":0,
                         "location":table.location,"managedRootId":table.root_id});
    writeln!(std::io::stdout().lock(), "{fixture}")?;
    Ok(())
}

async fn seed_placement(
    storage: &ScopedStorage,
    catalog: &CatalogWriter,
    uri: &str,
) -> Result<SeededTable, Box<dyn Error>> {
    let root = ManagedDeltaStorage::open(uri, arco_storage::from_bucket)?;
    catalog
        .create_catalog(managed_delta::CATALOG, None, WriteOptions::default())
        .await?;
    catalog
        .create_schema(
            managed_delta::CATALOG,
            managed_delta::SCHEMA,
            None,
            WriteOptions::default(),
        )
        .await?;
    let root_id = Uuid::now_v7();
    publish(
        storage,
        1,
        [
            principal(),
            object(WORKSPACE, "METASTORE", WORKSPACE),
            grant("native-root-manage", WORKSPACE, "METASTORE", "MANAGE"),
            MetastoreMutation::ManagedRootUpserted(ManagedRootRecord {
                root_id: root_id.to_string(),
                name: "flow-native-proof".into(),
                workspace_id: WORKSPACE.into(),
                url: root.workspace_uri(storage),
                owner: PRINCIPAL.into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: Utc::now().timestamp_millis(),
                properties: BTreeMap::new(),
            }),
        ],
    )
    .await?;
    let placement = catalog
        .allocate_managed_delta(
            &root,
            &ManagedDeltaAllocation {
                operation_id: Uuid::now_v7(),
                owner: PRINCIPAL.into(),
                provisioning_fingerprint: "native-flow-managed-root-proof".into(),
            },
            WriteOptions::default(),
        )
        .await?;
    let table_id = placement.table_id.to_string();
    let table_name = format!(
        "{}.{}.{}",
        managed_delta::CATALOG,
        managed_delta::SCHEMA,
        managed_delta::TABLE
    );
    publish(
        storage,
        5,
        [
            object(&table_id, "TABLE", &table_name),
            grant("native-output-modify", &table_id, "TABLE", "MODIFY"),
        ],
    )
    .await?;
    let table = CatalogReader::new(storage.clone())
        .get_table_by_id(&table_id)
        .await?
        .ok_or("the allocated table is missing")?;
    let analytical = managed_delta::resolve_analytical_storage(Some(&root), storage, &table)
        .await?
        .ok_or("the allocated table has no analytical store")?;
    Ok(SeededTable {
        id: placement.table_id,
        columns: &managed_delta::TABLE_COLUMNS,
        location: Some(placement.location),
        root_id: Some(root_id),
        analytical: Some(analytical),
    })
}

async fn seed_legacy_table(
    storage: &ScopedStorage,
    catalog: &CatalogWriter,
) -> Result<SeededTable, Box<dyn Error>> {
    catalog
        .create_namespace("analytics", None, WriteOptions::default())
        .await?;
    let table = catalog
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "native_output".into(),
                description: None,
                location: None,
                format: Some("delta".into()),
                table_type: Some("MANAGED".into()),
                properties: None,
                columns: vec![ColumnDefinition {
                    name: "value".into(),
                    data_type: "INT64".into(),
                    is_nullable: false,
                    ordinal: 0,
                    description: None,
                }],
            },
            WriteOptions::default(),
        )
        .await?;
    publish(
        storage,
        1,
        [
            principal(),
            object(&table.id, "TABLE", "analytics.native_output"),
            grant("native-output-modify", &table.id, "TABLE", "MODIFY"),
        ],
    )
    .await?;
    Ok(SeededTable {
        id: Uuid::parse_str(&table.id)?,
        columns: &LEGACY_COLUMNS,
        location: None,
        root_id: None,
        analytical: None,
    })
}

async fn publish(
    storage: &ScopedStorage,
    first_sequence: u64,
    mutations: impl IntoIterator<Item = MetastoreMutation>,
) -> Result<(), Box<dyn Error>> {
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE)?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    for (sequence, mutation) in (first_sequence..).zip(mutations) {
        let id = format!("native-delta-fixture-{sequence}");
        ledger
            .append_event(&MetastoreEvent::new_scoped(&scope, &id, sequence, mutation))
            .await?;
    }
    publish_current_metastore_projection(storage, &ProjectionRegistry::default()).await?;
    Ok(())
}

fn principal() -> MetastoreMutation {
    MetastoreMutation::PrincipalUpserted(PrincipalRecord {
        principal_id: PRINCIPAL.into(),
        name: PRINCIPAL.into(),
        principal_kind: PrincipalKind::User,
        owner: "fixture-owner".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: Utc::now().timestamp_millis(),
        properties: BTreeMap::new(),
    })
}

fn object(id: &str, kind: &str, name: &str) -> MetastoreMutation {
    MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
        object_id: id.into(),
        object_type: kind.into(),
        qualified_name: name.into(),
        owner: "fixture-owner".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: Utc::now().timestamp_millis(),
        properties: BTreeMap::new(),
    })
}

fn grant(id: &str, object: &str, kind: &str, privilege: &str) -> MetastoreMutation {
    MetastoreMutation::GrantUpserted(GrantRecord {
        grant_id: id.into(),
        object_id: object.into(),
        object_type: kind.into(),
        principal_id: PRINCIPAL.into(),
        privilege: privilege.into(),
        owner: "fixture-owner".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: Utc::now().timestamp_millis(),
        properties: BTreeMap::new(),
        identity_cut: None,
    })
}

fn parquet(path: impl AsRef<Path>, names: &[&str], value: i64) -> Result<(), Box<dyn Error>> {
    let fields: Vec<_> = names
        .iter()
        .map(|&name| Field::new(name, DataType::Int64, false))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let columns = names
        .iter()
        .map(|_| -> ArrayRef { Arc::new(Int64Array::from(vec![value])) })
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create(path)?, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}
