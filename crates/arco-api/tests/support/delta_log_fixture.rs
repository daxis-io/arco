//! Managed Delta log and Parquet fixtures shared with the Kernel qualification.

use std::fmt::Write as _;
use std::sync::Arc;

use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{DeltaPaths, ScopedStorage};
use arrow::array::{ArrayRef, Date32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

pub async fn delta_fixture_commit(
    storage: &ScopedStorage,
    paths: &DeltaPaths,
    version: i64,
    parquet: Bytes,
    fields: &[(&str, &str)],
    protocol: Option<Value>,
) -> String {
    let file = format!("orders-{version}.parquet");
    assert!(matches!(
        storage
            .put_raw(
                &format!("{}/{}", paths.table_root(), file),
                parquet.clone(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap(),
        WriteResult::Success { .. },
    ));
    let mut actions = Vec::new();
    actions.push(json!({"commitInfo": {"operation": "WRITE"}}));
    if version == 0 {
        actions.push(json!({"protocol": protocol.unwrap_or_else(|| json!({
            "minReaderVersion": 1, "minWriterVersion": 2
        }))}));
        let fields = fields.iter().map(|(name, data_type)| {
                json!({"name": name, "type": data_type, "nullable": false, "metadata": {}})
            }).collect::<Vec<_>>();
        actions.push(json!({"metaData": {
            "id": "d97c39b0-72c5-49b8-9f49-28fe5c9e5cee",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
            "partitionColumns": [], "configuration": {},
        }}));
    }
    actions.push(json!({"add": {
        "path": file, "partitionValues": {}, "size": parquet.len(), "modificationTime": 0,
        "dataChange": true, "tags": {"arco.content.sha256": hex::encode(Sha256::digest(&parquet))},
    }}));
    let mut payload = String::new();
    for action in actions {
        writeln!(payload, "{action}").expect("serialize log action");
    }
    payload
}

pub fn orders_parquet(amounts: &[i64]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("day", DataType::Date32, false),
        Field::new("amount_cents", DataType::Int64, false),
        Field::new("status", DataType::Utf8, false),
    ]));
    fixture_parquet(
        schema,
        vec![
            Arc::new(Date32Array::from(vec![20_454; amounts.len()])),
            Arc::new(Int64Array::from(amounts.to_vec())),
            Arc::new(StringArray::from(vec!["paid"; amounts.len()])),
        ],
    )
}

pub fn fixture_parquet(schema: Arc<Schema>, arrays: Vec<ArrayRef>) -> Bytes {
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    Bytes::from(writer.into_inner().unwrap())
}
