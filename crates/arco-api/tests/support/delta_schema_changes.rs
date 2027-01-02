//! Bounded reads of managed Delta tables whose columns change partway through their history.
//!
//! Path covered: the composed API router. The tests write the data files straight to storage, and
//! stage and commit each fixture log through the native commit route, so the coordinator records
//! its digest. They then read through the descriptor and bundle routes. Bypassed: the native append
//! validator (`validate_native_delta_append`), which this lower-level path does not call,
//! object-store adapters (storage is in memory) and the external engine that evaluates a bundle.
//!
//! The fixtures are described in `tests/fixtures/delta-schema-changes/README.md`.

use std::path::PathBuf;

use arrow::array::Int32Array;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::*;

const REFUSED: &str = "delta_read_unsupported_log";

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/delta-schema-changes")
}

struct PublishedTable {
    fixture: TableReadFixture,
    router: Router,
    token: String,
    source: PathBuf,
}

impl PublishedTable {
    async fn new(table: &str) -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let (fixture, paths) = managed_delta_fixture_with_columns(
            Arc::clone(&backend),
            STORAGE_ROOT,
            WORKSPACE,
            "schema_changes",
            "A table whose columns change.",
            BTreeMap::new(),
            &[("id", "long"), ("name", "string")],
        )
        .await;
        let source = fixture_root().join(table);
        for entry in std::fs::read_dir(&source).unwrap() {
            let entry = entry.unwrap();
            if !entry.file_type().unwrap().is_file() {
                continue;
            }
            let name = entry.file_name().into_string().unwrap();
            fixture
                .storage
                .put_raw(
                    &format!("{}/{name}", paths.table_root()),
                    std::fs::read(entry.path()).unwrap().into(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        Self {
            fixture,
            router: production_rs256_router(backend, STORAGE_ROOT),
            token: table_read_rs256_jwt(TENANT, WORKSPACE, READER),
            source,
        }
    }

    fn log(&self, version: i64) -> String {
        let path = self.source.join(format!("_delta_log/{version:020}.json"));
        std::fs::read_to_string(path).unwrap()
    }

    async fn commit(&self, version: i64) {
        let log = self.log(version);
        let table_id = &self.fixture.table_id;
        commit_delta(&self.router, table_id, &self.token, version, &log).await;
    }

    async fn post(&self, extension: &str, body: Value) -> (StatusCode, Value) {
        let path = extension_path(extension, &self.fixture.table_id);
        post_json(&self.router, &path, &self.token, body).await
    }

    async fn assert_refused(&self, version: i64) {
        for (extension, body) in [
            ("table-descriptors", json!({"delta_version": version})),
            (
                "table-reads",
                json!({"delta_version": version, "expected_snapshot_id": "0".repeat(64)}),
            ),
        ] {
            let (status, error) = self.post(extension, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{version}: {error}");
            assert_eq!(
                error.pointer("/error/message").and_then(Value::as_str),
                Some(REFUSED),
                "{version}: {error}"
            );
        }
    }

    /// The version 0 descriptor and the bundle read under its pin.
    async fn read_version_0(&self) -> (Value, Value) {
        let (status, descriptor) = self
            .post("table-descriptors", json!({"delta_version": 0}))
            .await;
        assert_eq!(status, StatusCode::OK, "{descriptor}");
        let pin = descriptor.pointer("/input_identity/snapshot_id").unwrap();
        let body = json!({"delta_version": 0, "expected_snapshot_id": pin});
        let (status, bundle) = self.post("table-reads", body).await;
        assert_eq!(status, StatusCode::OK, "{bundle}");
        (descriptor, bundle.get("objects").unwrap().clone())
    }
}

/// Publishes a table, and checks that version 0 reads the same before and after the later
/// versions exist and that each later version, including the latest, is refused. Returns the
/// contents of the version 0 data file that the bundle discloses.
async fn version_0_stays_readable_and_later_versions_are_refused(table: &str) -> RecordBatch {
    let published = PublishedTable::new(table).await;
    published.commit(0).await;
    let before = published.read_version_0().await;
    let mut latest = 0;
    for version in 1..=2 {
        published.commit(version).await;
        latest = version;
    }
    assert!(
        !published
            .source
            .join("_delta_log/00000000000000000003.json")
            .exists()
    );
    for version in 1..=latest {
        published.assert_refused(version).await;
    }
    // A request has no way to say "latest": without a version it is not a Delta read at all.
    let (status, error) = published.post("table-descriptors", json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(
        error.pointer("/error/message").and_then(Value::as_str),
        Some("table_read_unsupported_format")
    );
    let (descriptor, objects) = published.read_version_0().await;
    assert_eq!((&descriptor, &objects), (&before.0, &before.1));

    let expected: Value =
        serde_json::from_slice(&std::fs::read(fixture_root().join("expected.json")).unwrap())
            .unwrap();
    let case = expected.pointer(&format!("/{table}/versions/0")).unwrap();
    let schema: Vec<Value> = descriptor
        .get("schema")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|column| json!([column["name"], column["type"]]))
        .collect();
    assert_eq!(json!(schema), case["schema"]);

    let objects = objects.as_array().unwrap();
    let paths: Vec<_> = objects.iter().map(|object| &object["path"]).collect();
    assert_eq!(
        paths,
        ["_delta_log/00000000000000000000.json", "part-v0.parquet"]
    );
    let bytes = |index: usize| {
        let object = objects.get(index).unwrap();
        let encoded = object.get("data_base64").and_then(Value::as_str).unwrap();
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).unwrap()
    };
    assert_eq!(bytes(0), published.log(0).into_bytes());
    let data = bytes(1);
    assert_eq!(
        data,
        std::fs::read(published.source.join("part-v0.parquet")).unwrap()
    );

    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data)).unwrap();
    let mut batches: Vec<_> = reader.build().unwrap().map(Result::unwrap).collect();
    assert_eq!(batches.len(), 1);
    let batch = batches.remove(0);
    let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
    let names = batch.column(1).as_any().downcast_ref::<StringArray>();
    let rows: Vec<Value> = ids
        .unwrap()
        .iter()
        .zip(names.unwrap())
        .map(|(id, name)| json!([id, name]))
        .collect();
    assert_eq!(json!(rows), case["rows"]);
    batch
}

fn column_names(batch: &RecordBatch) -> Vec<String> {
    let schema = batch.schema();
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[test]
fn delta_schema_change_fixture_bytes_match_their_recorded_sha256() {
    let sums = std::fs::read_to_string(fixture_root().join("SHA256SUMS")).unwrap();
    assert_eq!(sums.lines().count(), 34);
    for line in sums.lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(fixture_root().join(file)).unwrap();
        assert_eq!(hex::encode(Sha256::digest(bytes)), expected, "{file}");
    }
}

#[tokio::test]
async fn bounded_delta_reader_refuses_versions_after_an_added_column_and_keeps_version_0() {
    let file = version_0_stays_readable_and_later_versions_are_refused("added-column").await;
    assert_eq!(column_names(&file), ["id", "name"]);
}

/// The descriptor omits the undeclared column, but the bundle holds the original file with that
/// column's values. This is the documented contract: a table read requires full-table `SELECT` and
/// discloses complete files. An engine that reads the file must leave the column out.
///
/// The test publishes through the lower-level storage and commit path, which bypasses the native
/// append validator, so it does not show that a validated append can produce this table.
#[tokio::test]
async fn bounded_delta_reader_discloses_an_undeclared_column_only_inside_the_version_0_file() {
    let file = version_0_stays_readable_and_later_versions_are_refused("hidden-column").await;
    assert_eq!(column_names(&file), ["id", "name", "score"]);
    let scores = file.column(2).as_any().downcast_ref::<Int32Array>();
    assert_eq!(scores.unwrap(), &Int32Array::from(vec![10, 20, 30]));
}

/// Every version is refused, including version 0, because the protocol is not (1, 2). The native
/// commit route still publishes the logs, because it does not parse them.
#[tokio::test]
async fn bounded_delta_reader_refuses_every_version_of_a_column_mapped_table() {
    for table in ["column-mapping-name", "column-mapping-id"] {
        let published = PublishedTable::new(table).await;
        for version in 0..=6 {
            published.commit(version).await;
            published.assert_refused(version).await;
        }
        published.assert_refused(0).await;
    }
}
