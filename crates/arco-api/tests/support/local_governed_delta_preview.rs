//! Loopback qualification of the production governed Delta preview router.

use std::env;
use std::fs;
use std::io::Read as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use arco_core::canonical_json::to_canonical_bytes;
use arco_core::storage::ObjectMeta;
use arco_storage_object_store::exact_provider_version;
use arrow::array::Array as _;
use arrow::datatypes::Date32Type;
use base64::Engine as _;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, UnixListener};

use super::*;

#[path = "local_governed_delta_preview_observer.rs"]
mod observer;

const DATA: &str = "part-00000.snappy.parquet";
const LOG: &str = "_delta_log/00000000000000000000.json";
const DATA_SHA: &str = "55deb795ce237f5eecdc6ba8114f779213cf501775564408593ded80363c6a5d";
const LOG_SHA: &str = "f57e2c0deac64ad9598fcd20de430d2c60f58295efed8edc28687ccf0033e4d8";
const ORDERS_DATA: &str = "orders-0.parquet";
const ORDERS_DATA_SHA: &str = "41d79b628ad469567b33b3188d4361f25526cd5228b3799b63320b170c48ba94";
const ORDERS_LOG_SHA: &str = "c1daaf607a4e042c725ff0bb49509dbc948020c7d9a3aa552a3cb6cf75890a9b";
const BENCHMARK_MANIFEST_SHA: &str =
    "38dbd93fc6c6a8c19f0119752188657aad665b4fde77f5ce75d118e1fb225735";
const BENCHMARK_FILES_SHA: &str =
    "fadf7133121da312d90e7eee4bca18b57837d82f3e9e5509f87e44645c7ca870";
const BENCHMARK_TURNTABLE_COMMIT: &str = "4ba15f12621adbd00109b3ba5323424351e70cb3";
const ORDERS_FIELDS: &[(&str, &str)] = &[
    ("order_id", "string"),
    ("day", "date"),
    ("status", "string"),
    ("currency", "string"),
    ("amount_cents", "long"),
];
const OTHER_READER: &str = "user_unrelated";
const ACTIVATION: &str = "user_activation";
const SELECT_DENIED: &str = "credential_scope_denied:authz_absence_of_allow";
const CHANGED_OBJECT: &str = "delta_read_object_identity_mismatch";

static BUCKET_PATH: OnceLock<String> = OnceLock::new();
static ANALYTICAL: AtomicUsize = AtomicUsize::new(0);
static CONDITIONAL_GETS: AtomicUsize = AtomicUsize::new(0);
static PARTIAL_REPLIES: AtomicUsize = AtomicUsize::new(0);
static PRECONDITION_REPLIES: AtomicUsize = AtomicUsize::new(0);

fn observe_request(
    method: &str,
    host: &str,
    path: &str,
    prefix: Option<&str>,
    if_match: bool,
    _if_none_match_star: bool,
) {
    let bucket = BUCKET_PATH.get().unwrap();
    if host != "127.0.0.1"
        || !(path == bucket
            || path
                .strip_prefix(bucket)
                .is_some_and(|suffix| suffix.starts_with('/')))
    {
        // A panic in a request task would leave the server listening.
        std::process::abort();
    }
    if analytical_request(method, path, prefix) {
        ANALYTICAL.fetch_add(1, Ordering::Relaxed);
        if method == "GET" && if_match {
            CONDITIONAL_GETS.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn analytical_request(method: &str, path: &str, prefix: Option<&str>) -> bool {
    // An unclassified bucket listing could also touch analytical objects.
    path.contains("/tables/")
        || (method == "GET"
            && path.trim_end_matches('/') == BUCKET_PATH.get().unwrap()
            && prefix.is_none_or(|p| p.contains("/tables/")))
}

fn observe_response(method: &str, _: usize, status: Option<u16>, _: bool) {
    if method == "GET" {
        match status {
            Some(206) => PARTIAL_REPLIES.fetch_add(1, Ordering::Relaxed),
            Some(412) => PRECONDITION_REPLIES.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
    }
}

fn validate_storage() -> (String, String) {
    for (name, _) in env::vars_os() {
        let name = name.to_string_lossy().to_ascii_uppercase();
        assert!(!matches!(
            name.as_str(),
            "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY"
        ));
        assert!(
            !name.starts_with("AWS_")
                || matches!(
                    name.as_str(),
                    "AWS_ENDPOINT"
                        | "AWS_ALLOW_HTTP"
                        | "AWS_REGION"
                        | "AWS_ACCESS_KEY_ID"
                        | "AWS_SECRET_ACCESS_KEY"
                )
        );
    }
    let run = env::var("ARCO_PREVIEW_RUN").unwrap();
    assert_eq!(Uuid::parse_str(&run).unwrap().simple().to_string(), run);
    let endpoint = env::var("AWS_ENDPOINT").unwrap();
    let url = reqwest::Url::parse(&endpoint).unwrap();
    let port = url.port().unwrap();
    assert!(port > 1024);
    assert_eq!(endpoint, format!("http://127.0.0.1:{port}"));
    let bucket = format!("arco-preview-{run}");
    BUCKET_PATH.set(format!("/{bucket}")).unwrap();
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver {
            before: observe_request,
            after: observe_response,
        })
        .unwrap();
    (format!("s3://{bucket}"), format!("preview-{run}"))
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn oracle(dir: &Path) -> (Bytes, String, Value) {
    let data = Bytes::from(fs::read(dir.join(DATA)).unwrap());
    let log = fs::read_to_string(dir.join(LOG)).unwrap();
    assert_eq!(digest(&data), DATA_SHA);
    assert_eq!(digest(log.as_bytes()), LOG_SHA);
    let reader = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
    let metadata = reader.metadata();
    assert_eq!(metadata.file_metadata().num_rows(), 4);
    assert_eq!(metadata.file_metadata().schema_descr().num_columns(), 2);
    assert!(
        metadata
            .row_groups()
            .iter()
            .flat_map(RowGroupMetaData::columns)
            .all(|column| column.compression() == Compression::SNAPPY
                && column.column_path().parts().len() == 1)
    );
    let mut sums = BTreeMap::<String, i64>::new();
    for batch in reader.build().unwrap() {
        let batch = batch.unwrap();
        assert_eq!(batch.schema().field(0).name(), "category");
        assert_eq!(batch.schema().field(1).name(), "value");
        let categories = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(categories.null_count() + values.null_count(), 0);
        for (category, value) in categories.iter().flatten().zip(values.values()) {
            *sums.entry(category.into()).or_default() += value;
        }
    }
    assert_eq!(
        sums,
        BTreeMap::from([("alpha".into(), 7), ("beta".into(), 10)])
    );
    let mut committed = String::new();
    for line in log.lines() {
        let mut action: Value = serde_json::from_str(line).unwrap();
        if let Some(add) = action.get_mut("add") {
            assert_eq!(add["path"], DATA);
            assert_eq!(add["size"], data.len());
            // The governed reader admits a bounded Add shape and requires a content digest.
            add.as_object_mut().unwrap().remove("stats");
            add["tags"] = json!({"arco.content.sha256": DATA_SHA});
            writeln!(committed, "{action}").unwrap();
        } else {
            writeln!(committed, "{line}").unwrap();
        }
    }
    (
        data,
        committed,
        json!({"compression":"SNAPPY","rows":4,"grouped_sums":sums}),
    )
}

fn pinned_member(path: &Path, size: usize, sha: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(size);
    fs::File::open(path)
        .unwrap()
        .take(u64::try_from(size).unwrap() + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes.len(), size, "{}", path.display());
    assert_eq!(digest(&bytes), sha, "{}", path.display());
    bytes
}

fn orders_oracle(dir: &Path) -> (Bytes, String, Value) {
    let data = Bytes::from(pinned_member(&dir.join(ORDERS_DATA), 1374, ORDERS_DATA_SHA));
    let log = String::from_utf8(pinned_member(&dir.join(LOG), 885, ORDERS_LOG_SHA)).unwrap();
    let (reader, schema) = orders_reader(&data, &log);
    assert_eq!(reader.metadata().file_metadata().num_rows(), 2);
    let expected = RecordBatch::try_new(
        reader.schema().clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Date32Array::from(vec![20_454; 2])),
            Arc::new(StringArray::from(vec!["paid", "paid"])),
            Arc::new(StringArray::from(vec!["USD", "USD"])),
            Arc::new(Int64Array::from(vec![1000, -200])),
        ],
    )
    .unwrap();
    let mut batches = reader.build().unwrap();
    assert_eq!(batches.next().unwrap().unwrap(), expected);
    assert!(batches.next().is_none());
    (
        data,
        log,
        json!({"compression":"UNCOMPRESSED","rows":2,"delta_schema":schema,
        "paid_usd_daily":{"day":"2026-01-01","total_cents":800,"order_count":2}}),
    )
}

fn orders_reader(data: &Bytes, log: &str) -> (ParquetRecordBatchReaderBuilder<Bytes>, Value) {
    let metadata = log
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find_map(|action| action.get("metaData").cloned())
        .unwrap();
    let schema: Value = serde_json::from_str(
        metadata
            .get("schemaString")
            .and_then(Value::as_str)
            .unwrap(),
    )
    .unwrap();
    let fields = ORDERS_FIELDS
        .iter()
        .map(|(name, ty)| json!({"name":name,"type":ty,"nullable":false,"metadata":{}}))
        .collect::<Vec<_>>();
    assert_eq!(schema, json!({"type":"struct","fields":fields}));
    assert_eq!(metadata.get("partitionColumns"), Some(&json!([])));
    let reader = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
    let parquet = reader.metadata();
    assert_eq!(parquet.file_metadata().schema_descr().num_columns(), 5);
    assert!(
        parquet
            .row_groups()
            .iter()
            .flat_map(RowGroupMetaData::columns)
            .all(|column| column.compression() == Compression::UNCOMPRESSED
                && column.column_path().parts().len() == 1)
    );
    let expected_schema = Arc::new(Schema::new(
        ORDERS_FIELDS
            .iter()
            .zip([
                DataType::Utf8,
                DataType::Date32,
                DataType::Utf8,
                DataType::Utf8,
                DataType::Int64,
            ])
            .map(|((name, _), ty)| Field::new(*name, ty, false))
            .collect::<Vec<_>>(),
    ));
    assert_eq!(reader.schema(), &expected_schema);
    (reader, schema)
}

#[allow(
    clippy::indexing_slicing,
    reason = "reads fixed pinned manifest and Arrow field order"
)]
fn benchmark_oracle(dir: &Path) -> ((Bytes, String, Value), Value) {
    let manifest: Value = serde_json::from_slice(&pinned_member(
        &dir.join("manifest.json"),
        4758,
        BENCHMARK_MANIFEST_SHA,
    ))
    .unwrap();
    let files = &manifest["files"];
    assert_eq!(
        digest(&to_canonical_bytes(files).unwrap()),
        BENCHMARK_FILES_SHA
    );
    assert_eq!(manifest["files_sha256"], BENCHMARK_FILES_SHA);
    let read = |index: usize, path: &str, size: usize| {
        let pin = &files[index];
        assert_eq!(pin["path"], path);
        assert_eq!(pin["byte_size"], size);
        pinned_member(&dir.join(path), size, pin["sha256"].as_str().unwrap())
    };
    let log = String::from_utf8(read(0, LOG, 888)).unwrap();
    let data = Bytes::from(read(1, ORDERS_DATA, 1_461_653));
    let (reader, schema) = orders_reader(&data, &log);
    let parquet = benchmark_parquet(&data, &reader, &schema, &manifest);
    let pin = json!({
        "fixture":manifest["fixture"], "manifest_version":manifest["manifest_version"],
        "manifest_path":"qualification/preview-benchmark-orders/manifest.json",
        "manifest_sha256":BENCHMARK_MANIFEST_SHA, "files_sha256":BENCHMARK_FILES_SHA,
        "turntable_commit":BENCHMARK_TURNTABLE_COMMIT,
        "delta_version":manifest["delta"]["version"], "delta_table_id":manifest["delta"]["table_id"]
    });
    ((data, log, parquet), pin)
}
#[allow(
    clippy::indexing_slicing,
    reason = "reads fixed Arrow and manifest field order"
)]
fn benchmark_parquet(
    data: &Bytes,
    reader: &ParquetRecordBatchReaderBuilder<Bytes>,
    schema: &Value,
    manifest: &Value,
) -> Value {
    let parquet = reader.metadata();
    assert_eq!(parquet.file_metadata().num_rows(), 32_768);
    assert_eq!(parquet.num_row_groups(), 4);
    let groups = manifest["parquet"]["row_groups"].as_array().unwrap();
    assert_eq!(groups.len(), parquet.num_row_groups());

    let params = &manifest["query"]["params"];
    let parse_day = |value: &Value| {
        value
            .as_str()
            .unwrap()
            .parse::<chrono::NaiveDate>()
            .unwrap()
    };
    let start = parse_day(&params["start_date"]);
    let end = parse_day(&params["end_date"]);
    let status = params["status"].as_str().unwrap();
    let mut totals = BTreeMap::<_, (i128, u64)>::new();
    for (index, (group, pin)) in parquet.row_groups().iter().zip(groups).enumerate() {
        assert_eq!(group.num_rows(), 8_192);
        assert_eq!(pin["row_count"], group.num_rows());
        assert_eq!(pin["first_row"], index * 8_192);
        let spans = || group.columns().iter().map(ColumnChunkMetaData::byte_range);
        assert_eq!(
            pin["start_byte"],
            spans().map(|(offset, _)| offset).min().unwrap()
        );
        assert_eq!(
            pin["end_byte_exclusive"],
            spans().map(|(offset, size)| offset + size).max().unwrap()
        );

        let day = parse_day(&pin["day"]);
        let batches = ParquetRecordBatchReaderBuilder::try_new(data.clone())
            .unwrap()
            .with_row_groups(vec![index])
            .build()
            .unwrap();
        for batch in batches {
            let batch = batch.unwrap();
            let days = batch
                .column(1)
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap();
            let statuses = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let amounts = batch
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(
                days.values()
                    .iter()
                    .all(|value| Date32Type::to_naive_date(*value) == day)
            );
            assert_eq!(
                days.null_count() + statuses.null_count() + amounts.null_count(),
                0
            );
            if (start..end).contains(&day) {
                for (row_status, amount) in statuses.iter().flatten().zip(amounts.values()) {
                    if row_status == status {
                        let (total, count) = totals.entry(day).or_default();
                        *total += i128::from(*amount);
                        *count += 1;
                    }
                }
            }
        }
    }
    let rows: Vec<_> = totals.into_iter().map(|(day, (cents, count))| {
        json!({"day":day.to_string(),"total_cents":cents.to_string(),"order_count":count})
    }).collect();
    assert_eq!(json!(rows), manifest["native_expected"]["rows"]);
    json!({"compression":"UNCOMPRESSED","rows":32_768,"row_groups":groups,
        "delta_schema":schema,"query_rows":rows})
}

fn proof_range_end(byte_size: usize) -> usize {
    // The owner caps each request at 1 MiB. The proof always starts at byte 1.
    (byte_size - 1).min(1024 * 1024 + 1)
}

#[test]
fn preview_proof_range_respects_owner_limit() {
    assert_eq!(proof_range_end(888), 887);
    assert_eq!(proof_range_end(1_374), 1_373);
    assert_eq!(proof_range_end(1_461_653), 1_048_577);
}

fn jwt(workspace: &str, sub: &str, exp: u64, key: &jsonwebtoken::EncodingKey) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &json!({"tenant":TENANT,"workspace":workspace,"sub":sub,
                "iss":JWT_ISSUER,"aud":JWT_AUDIENCE,"exp":exp}),
        key,
    )
    .unwrap()
}

fn router(config: Config, backend: Arc<dyn StorageBackend>) -> Router {
    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router()
}

struct Preview {
    client: reqwest::Client,
    url: String,
}

impl Preview {
    async fn post(
        &self,
        operation: &str,
        token: &str,
        body: &Value,
        expected: StatusCode,
    ) -> Value {
        let response = self
            .client
            .post(format!("{}/{operation}", self.url))
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        if status.is_success() {
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert!(!response.headers().contains_key(header::ETAG));
        }
        let body: Value = response.json().await.unwrap();
        assert_eq!(
            status,
            expected,
            "{operation} ({})",
            body.pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("no typed error")
        );
        if !status.is_success() {
            assert!(body.get("data_base64").is_none());
        }
        body
    }

    async fn denied(
        &self,
        operation: &str,
        token: &str,
        body: &Value,
        status: StatusCode,
        code: &str,
        message: &str,
    ) -> Value {
        let before = ANALYTICAL.load(Ordering::Relaxed);
        let result = self.post(operation, token, body, status).await;
        assert_error(&result, code, message);
        let attempts = ANALYTICAL.load(Ordering::Relaxed) - before;
        assert_eq!(attempts, 0, "{operation}");
        json!({"operation":operation,"status":status.as_u16(),"error":result.get("error"),
               "analytical_s3_attempts":attempts})
    }

    #[allow(
        clippy::indexing_slicing,
        reason = "checks the fixed wire shape and fixture interval"
    )]
    async fn range(
        &self,
        token: &str,
        request: &Value,
        object: &Value,
        bytes: &[u8],
        meta: &ObjectMeta,
    ) -> Value {
        let file = object["path"].as_str().unwrap();
        let end = proof_range_end(bytes.len());
        let mut body = request.clone();
        body["request"] = json!({"action":"range","path":file,"start":1,"end":end});
        let before = [
            ANALYTICAL.load(Ordering::Relaxed),
            CONDITIONAL_GETS.load(Ordering::Relaxed),
            PARTIAL_REPLIES.load(Ordering::Relaxed),
        ];
        let result = self.post("objects", token, &body, StatusCode::OK).await;
        assert_eq!(ANALYTICAL.load(Ordering::Relaxed), before[0] + 1);
        assert_eq!(CONDITIONAL_GETS.load(Ordering::Relaxed), before[1] + 1);
        assert_eq!(PARTIAL_REPLIES.load(Ordering::Relaxed), before[2] + 1);
        assert_eq!(result["object"], *object);
        assert_eq!(
            result["input_identity"]["snapshot_id"],
            request["expected_snapshot_id"]
        );
        assert_eq!(result["range"], json!({"start":1,"end":end}));
        assert_eq!(
            result["object_version_sha256"],
            digest(meta.version.as_bytes())
        );
        let actual = base64::engine::general_purpose::STANDARD
            .decode(result["data_base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(actual, bytes[1..end]);
        json!({"owner_input_identity":result["input_identity"],"owner_object":result["object"],
               "owner_range":result["range"],"range_sha256":digest(&actual),
               "owner_object_version_sha256":result["object_version_sha256"],
               "provider_head":provider_evidence(meta),
               "minio_status":206,"if_match_gets":1})
    }
}

fn assert_error(result: &Value, code: &str, message: &str) {
    assert_eq!(
        result.get("error"),
        Some(&json!({"error_code":code,"message":message}))
    );
}

fn provider_evidence(meta: &ObjectMeta) -> Value {
    let etag = meta.etag.as_deref().unwrap();
    assert!(etag.starts_with('"') && etag.ends_with('"') && etag.len() > 2);
    let version_id = exact_provider_version(&meta.version).expect("non-null MinIO version ID");
    json!({"etag":etag,"version_id":version_id,"adapter_version_token_sha256":digest(meta.version.as_bytes())})
}

// This run retains the original and both replacements in its fresh versioned bucket.
async fn replacement_control(
    preview: &Preview,
    token: &str,
    request: &Value,
    storage: &ScopedStorage,
    path: &str,
    original: &Bytes,
    original_meta: &ObjectMeta,
) -> Value {
    let mut changed = original.to_vec();
    *changed.first_mut().unwrap() ^= 1;
    let mut results = Vec::new();
    for (bytes, same_content, provider_status, replies) in [
        (original.clone(), true, 206, &PARTIAL_REPLIES),
        (changed.into(), false, 412, &PRECONDITION_REPLIES),
    ] {
        assert!(matches!(
            storage
                .put_raw(path, bytes, WritePrecondition::None)
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
        let current = storage.head_raw(path).await.unwrap().unwrap();
        assert_eq!(current.etag == original_meta.etag, same_content);
        assert_ne!(
            exact_provider_version(&current.version),
            exact_provider_version(&original_meta.version)
        );
        let before = (
            ANALYTICAL.load(Ordering::Relaxed),
            CONDITIONAL_GETS.load(Ordering::Relaxed),
            replies.load(Ordering::Relaxed),
        );
        let result = preview
            .post("objects", token, request, StatusCode::CONFLICT)
            .await;
        assert_error(&result, "CONFLICT", CHANGED_OBJECT);
        assert_eq!(
            (
                ANALYTICAL.load(Ordering::Relaxed),
                CONDITIONAL_GETS.load(Ordering::Relaxed),
                replies.load(Ordering::Relaxed)
            ),
            (before.0 + 1, before.1 + 1, before.2 + 1)
        );
        results.push(json!({"replacement_has_same_content":same_content,"provider_head":provider_evidence(&current),
                            "minio_status":provider_status,"if_match_gets":1,
                            "owner_status":409,"owner_error":result.get("error")}));
    }
    json!(results)
}

struct SelectAdmin<'a> {
    router: &'a Router,
    path: String,
    token: String,
}

impl SelectAdmin<'_> {
    async fn set(&self, allowed: bool) -> u16 {
        let response = self
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(if allowed { "PUT" } else { "DELETE" })
                    .uri(&self.path)
                    .header(header::AUTHORIZATION, format!("Bearer {}", self.token))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        response.status().as_u16()
    }
}

fn write_token(path: &Path, token: &str) {
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    std::io::Write::write_all(&mut file, format!("{token}\n").as_bytes()).unwrap();
}

#[tokio::test]
#[ignore = "run with local_governed_delta_preview.py"]
async fn local_governed_delta_preview_minio() {
    run_preview(false).await;
}

#[tokio::test]
#[ignore = "run with local_governed_delta_preview.py --benchmark-orders-packet"]
async fn local_governed_delta_preview_benchmark_orders_minio() {
    run_preview(true).await;
}

#[allow(clippy::too_many_lines, clippy::indexing_slicing)]
async fn run_preview(benchmark: bool) {
    let (root, workspace) = validate_storage();
    let directory = std::path::PathBuf::from(env::var_os("ARCO_PREVIEW_DIRECTORY").unwrap());
    let serve = env::var_os("ARCO_PREVIEW_SERVE").is_some();
    let observed = env::var_os("ARCO_PREVIEW_OBSERVER").is_some();
    assert!(!observed || (benchmark && serve));
    let campaign = env::var_os("ARCO_PREVIEW_CAMPAIGN_NONCE").map(|nonce| {
        assert!(observed && cfg!(target_os = "linux"));
        observer::campaign_identity(nonce.to_str().unwrap())
    });
    let clock_ns = || campaign.as_ref().map(|_| observer::monotonic_ns());
    if observed {
        object_store::QUALIFICATION_LOOPBACK_ATTEMPT
            .set(observer::select_attempt)
            .unwrap();
    }
    let source = directory.join("oracle");
    let legacy_orders = env::var_os("ARCO_PREVIEW_ORDERS").is_some();
    assert!(!(benchmark && legacy_orders));
    let orders = legacy_orders || benchmark;
    let mut fixture_pin = None;
    let (name, data_file, description, grain, fields, (data, log, parquet)) = if orders {
        (
            "orders",
            ORDERS_DATA,
            "Synthetic paid orders in signed USD cents.",
            "one row per order",
            ORDERS_FIELDS,
            if benchmark {
                let (oracle, pin) = benchmark_oracle(&source);
                fixture_pin = Some(pin);
                oracle
            } else {
                orders_oracle(&source)
            },
        )
    } else {
        (
            "snappy",
            DATA,
            "Synthetic category values for the Snappy preview.",
            "one row per observation",
            &[("category", "string"), ("value", "long")][..],
            oracle(&source),
        )
    };
    let key = jsonwebtoken::EncodingKey::from_rsa_pem(
        env::var("ARCO_PREVIEW_PRIVATE_KEY").unwrap().as_bytes(),
    )
    .unwrap();
    let public_pem = fs::read_to_string(directory.join("issuer.pub.pem")).unwrap();
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let reader = jwt(&workspace, READER, exp, &key);
    let other = jwt(&workspace, OTHER_READER, exp, &key);
    let activation = jwt(&workspace, ACTIVATION, exp, &key);
    let wrong_key =
        jsonwebtoken::EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY_PEM.as_bytes()).unwrap();
    let untrusted = jwt(&workspace, READER, exp, &wrong_key);
    let backend = arco_storage::from_bucket(&root).unwrap();
    let seed_start_ns = clock_ns();
    let (fixture, paths) = managed_delta_fixture_with_columns(
        backend.clone(),
        &root,
        &workspace,
        name,
        description,
        BTreeMap::from([("arco.dataset.grain".into(), grain.into())]),
        fields,
    )
    .await;
    let table = &fixture.table_id;
    let data_key = format!("{}/{data_file}", paths.table_root());
    assert!(matches!(
        fixture
            .storage
            .put_raw(&data_key, data.clone(), WritePrecondition::DoesNotExist)
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    let mut config = production_rs256_config(&root);
    config.jwt.rs256_public_key_pem = Some(public_pem.into());
    let admin_router = router(config.clone(), backend.clone());
    let commit = commit_delta(&admin_router, table, &reader, 0, &log).await;
    let log_key = paths.delta_log_json(0).unwrap();
    assert_eq!(commit["delta_log_path"], log_key);
    let committed_log = fixture.storage.get_raw(&log_key).await.unwrap();
    assert_eq!(committed_log, log.as_bytes());
    assert_eq!(fixture.storage.get_raw(&data_key).await.unwrap(), data);
    set_fixture_modify(&fixture, LifecycleState::Deleted).await;
    append_unrelated_principal(&fixture).await;
    table_select_admin::seed_owner(&fixture.storage).await;
    governed_catalog_read::append_grant(&fixture.storage, table, ACTIVATION, "SELECT").await;
    let admin = SelectAdmin {
        router: &admin_router,
        path: format!("{}/{READER}", extension_path("table-select-grants", table)),
        token: jwt(&workspace, table_select_admin::OWNER, exp, &key),
    };
    let data_meta = fixture.storage.head_raw(&data_key).await.unwrap().unwrap();
    let log_meta = fixture.storage.head_raw(&log_key).await.unwrap().unwrap();
    let seed_end_ns = clock_ns();

    config.governed_catalog_read = Some(serde_json::from_value(json!({
        "tenant_id":TENANT,"workspace_id":workspace,"table_ids":[table],"delta_preview_table_ids":[table]
    })).unwrap());
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let mut owner = router(config.clone(), backend);
    if observed {
        owner = owner.layer(axum::middleware::from_fn(observer::owner_request));
    }
    let server = tokio::spawn(async move { axum::serve(listener, owner).await.unwrap() });
    let endpoint = format!("{origin}/api/2.1/unity-catalog");
    let preview = Preview {
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap(),
        url: format!("{endpoint}/extensions/delta-preview/{table}"),
    };

    let ordinary_stage = preview
        .client
        .post(format!(
            "{origin}/api/v1/delta/tables/{table}/commits/stage"
        ))
        .bearer_auth(&reader)
        .json(&json!({"payload":log}))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(ordinary_stage, StatusCode::NOT_FOUND);
    let prepare = json!({"delta_version":0});
    let untrusted_denial = preview
        .denied(
            "prepare",
            &untrusted,
            &prepare,
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "Invalid bearer token",
        )
        .await;
    let missing_select = preview
        .denied(
            "prepare",
            &other,
            &prepare,
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            SELECT_DENIED,
        )
        .await;
    let started = Instant::now();
    let reader_prepare_start_ns = clock_ns();
    let prepared = preview
        .post("prepare", &reader, &prepare, StatusCode::OK)
        .await;
    let reader_prepare_end_ns = clock_ns();
    assert_eq!(prepared["expires_in_seconds"], 60);
    let identity = &prepared["input_identity"];
    assert_eq!(identity["table_id"], *table);
    assert_eq!(identity["tenant"], TENANT);
    assert_eq!(identity["workspace"], workspace);
    assert_eq!(identity["delta_version"], 0);
    if let Some(pin) = &fixture_pin {
        assert_eq!(identity["delta_table_id"], pin["delta_table_id"]);
        assert_eq!(identity["delta_version"], pin["delta_version"]);
        assert_eq!(identity["byte_size"], data.len() + log.len());
        assert_eq!(identity["manifest_sha256"], pin["files_sha256"]);
    }
    let activation_pin = preview
        .post("prepare", &activation, &prepare, StatusCode::OK)
        .await;
    let activation_prepare_end_ns = clock_ns();
    assert_eq!(activation_pin["input_identity"], *identity);
    let mut request = json!({"preparation_id":prepared["preparation_id"], "delta_version":0,
        "expected_snapshot_id":identity["snapshot_id"],"request":{"action":"list"}});
    let manifest = preview
        .post("objects", &reader, &request, StatusCode::OK)
        .await;
    assert_eq!(manifest["input_identity"], *identity);
    let objects = manifest["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 2);
    for (object, path, bytes) in [
        (&objects[0], LOG, log.as_bytes()),
        (&objects[1], data_file, data.as_ref()),
    ] {
        assert_eq!(object["path"], path);
        assert_eq!(object["sha256"], digest(bytes));
        assert_eq!(object["byte_size"], bytes.len());
    }
    request["request"] = json!({"action":"head","path":data_file});
    let head = preview
        .post("objects", &reader, &request, StatusCode::OK)
        .await;
    assert_eq!(
        head,
        json!({"input_identity":identity,"objects":[objects[1]]})
    );
    let log_range = preview
        .range(&reader, &request, &objects[0], log.as_bytes(), &log_meta)
        .await;
    let baseline = preview
        .range(&reader, &request, &objects[1], &data, &data_meta)
        .await;
    request["request"] =
        json!({"action":"range","path":data_file,"start":1,"end":proof_range_end(data.len())});
    let replay_denial = preview
        .denied(
            "objects",
            &other,
            &request,
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "delta_read_binding_scope_denied",
        )
        .await;
    let delete_status = admin.set(false).await;
    let withdrawn = preview
        .denied(
            "objects",
            &reader,
            &request,
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            SELECT_DENIED,
        )
        .await;
    let put_status = admin.set(true).await;
    let mut list_request = request.clone();
    list_request["request"] = json!({"action":"list"});
    let restored_manifest = preview
        .post("objects", &reader, &list_request, StatusCode::OK)
        .await;
    assert_eq!(restored_manifest, manifest);
    let restored_meta = fixture.storage.head_raw(&data_key).await.unwrap().unwrap();
    let restored = preview
        .range(&reader, &request, &objects[1], &data, &restored_meta)
        .await;
    assert_eq!(restored, baseline);
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_mins(1));

    let replacement = if serve {
        Value::Null
    } else {
        replacement_control(
            &preview,
            &reader,
            &request,
            &fixture.storage,
            &data_key,
            &data,
            &data_meta,
        )
        .await
    };
    let token_a = directory.join("reader-a.jwt");
    let token_b = directory.join("reader-b.jwt");
    let activation_token = directory.join("activation.jwt");
    if serve {
        write_token(&token_a, &reader);
        write_token(&token_b, &other);
        write_token(&activation_token, &activation);
    }
    let control_path = directory.join("control.sock");
    let control = serve.then(|| UnixListener::bind(&control_path).unwrap());
    let config_path = write_proof_json(
        &directory,
        "owner-config.json",
        &json!({
            "posture":config.posture,"debug":config.debug,"storage_bucket":root,
            "unity_catalog_table_reads_enabled":config.unity_catalog.table_reads_enabled,
            "governed_catalog_read":config.governed_catalog_read,
            "jwt":{"issuer":JWT_ISSUER,"audience":JWT_AUDIENCE,"public_key_file":directory.join("issuer.pub.pem")}
        }),
    );
    let staged_log_sha = digest(log.as_bytes());
    let orders_source_sha = if benchmark {
        Some(staged_log_sha.as_str())
    } else {
        legacy_orders.then_some(ORDERS_LOG_SHA)
    };
    let mut evidence = json!({
            "owner_origin":origin,"owner_config":config_path,"input_identity":identity,
            "turntable_arco":{"endpoint":endpoint,"table_id":table,"tenant":TENANT,"workspace":workspace,"delta_versions":[0]},
            "fixture_profile":if benchmark {"benchmark-orders"} else {name},"full_name":format!("preview.analytics.{name}"),
            "readers":{"a":{"principal":READER,"token_file":serve.then_some(token_a)},
                       "b":{"principal":OTHER_READER,"token_file":serve.then_some(token_b)}},
            "activation":{"principal":ACTIVATION,"token_file":serve.then_some(activation_token)},
            "serve":serve,"token_expires_at_epoch_seconds":exp,"control_socket":serve.then_some(control_path),
            "mount":{"ordinary_delta_stage_http":ordinary_stage.as_u16(),"preview_prepare_http":200,"owner_etag_header":null},
            "commit":commit,
            "log_sha256":{"axon_source":(!orders).then_some(LOG_SHA),"orders_source":orders_source_sha,
                          "staged":staged_log_sha,"committed":digest(&committed_log),"served":objects[0]["sha256"]},
            "parquet":parquet,"manifest":objects,
            "ranges":{"log":log_range,"parquet_before":baseline,"parquet_restored":restored},
            "denials":{"jwt_signed_by_untrusted_key":untrusted_denial,"reader_b_prepare":missing_select,
                       "reader_b_replays_a_preparation":replay_denial,"reader_a_after_select_delete":withdrawn},
            "select_admin":{"delete":delete_status,"put":put_status,"restored_same_preparation":true,
                            "restored_same_manifest":true,"elapsed_ms":elapsed.as_millis()},
            "replacement_control":replacement
    });
    if let Some(pin) = fixture_pin {
        evidence["fixture_pin"] = pin;
    }
    let journal = directory.join("arco-provider-attempts.jsonl");
    if observed {
        evidence["benchmark_observer"] = json!({
            "schema_version":1,"clock":"host-monotonic","journal":journal,
            "owner_request_id_header":"x-request-id",
            "bucket":root.strip_prefix("s3://").unwrap(),
            "prefix":format!("{}/{}/", fixture.storage.scope().prefix(), paths.table_root()),
            "paths":[LOG, data_file]
        });
    }
    let receipt = write_proof_json(&directory, "receipt.pending.json", &evidence);
    if let Some(campaign) = campaign {
        let reader_ttl_ns = observer::preparation_ttl_ns(&prepared);
        let activation_ttl_ns = observer::preparation_ttl_ns(&activation_pin);
        let reader_expires_by_ns = reader_prepare_end_ns.unwrap() + reader_ttl_ns;
        observer::write_setup_handoff(
            &directory,
            &json!({
                "schema_version":1, "campaign":campaign,
                "fixture_run_id":env::var("ARCO_PREVIEW_RUN").unwrap(),
                "fixture_manifest_sha256":BENCHMARK_MANIFEST_SHA,
                "fixture_files_sha256":BENCHMARK_FILES_SHA,
                "owner_receipt_sha256":digest(&fs::read(&receipt).unwrap()),
                "seed":{"start_ns":seed_start_ns.unwrap(),"end_ns":seed_end_ns.unwrap()},
                "reader_a":{
                    "preparation_id":prepared["preparation_id"], "principal":READER,
                    "input_identity":identity, "ttl_ns":reader_ttl_ns,
                    "expires_no_earlier_than_ns":reader_prepare_start_ns.unwrap() + reader_ttl_ns,
                    "expires_no_later_than_ns":reader_expires_by_ns
                },
                "readiness_capacity_clear_by_ns":reader_expires_by_ns.max(
                    activation_prepare_end_ns.unwrap() + activation_ttl_ns
                )
            }),
        );
    }
    fs::rename(receipt, directory.join("receipt.json")).unwrap();
    if let Some(control) = control {
        let expires = UNIX_EPOCH + Duration::from_secs(exp);
        tokio::time::timeout(
            expires.duration_since(SystemTime::now()).unwrap(),
            serve_control(control, &admin, observed.then_some(journal.as_path())),
        )
        .await
        .ok();
    }
    server.abort();
}

async fn serve_control(listener: UnixListener, admin: &SelectAdmin<'_>, journal: Option<&Path>) {
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut command = Vec::new();
        if !matches!(
            tokio::time::timeout(
                Duration::from_secs(2),
                (&mut stream).take(64).read_to_end(&mut command)
            )
            .await,
            Ok(Ok(_))
        ) {
            continue;
        }
        let reply = match command.as_slice() {
            b"revoke\n" => {
                assert_eq!(admin.set(false).await, 204);
                "204\n"
            }
            b"restore\n" => {
                assert_eq!(admin.set(true).await, 204);
                "204\n"
            }
            b"count\n" => {
                let count = format!("{}\n", ANALYTICAL.load(Ordering::Relaxed));
                let _ = stream.write_all(count.as_bytes()).await;
                continue;
            }
            b"stop\n" => {
                let _ = stream.write_all(b"stopped\n").await;
                break;
            }
            command => match (journal, std::str::from_utf8(command)) {
                (Some(journal), Ok(command))
                    if command
                        .strip_suffix('\n')
                        .and_then(|s| s.strip_prefix("observe "))
                        .is_some_and(|origin| {
                            observer::activate(origin, &env::var("AWS_ENDPOINT").unwrap(), journal)
                        }) =>
                {
                    "observing\n"
                }
                _ => "unknown command\n",
            },
        };
        let _ = stream.write_all(reply.as_bytes()).await;
    }
}
