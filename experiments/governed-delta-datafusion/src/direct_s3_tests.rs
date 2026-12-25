use super::*;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::parquet::arrow::ArrowWriter;
use object_store::client::HttpRequestBody;

pub(super) const BUCKET: &str = "arco-test-fixtures";
const HOST: &str = "arco-test-fixtures.s3.us-east-2.amazonaws.com";
pub(super) const PREFIX: &str =
    "arco-qualification/catalog-sts/019b2345-789a-7000-8000-0123456789ab/table/";
pub(super) const LOG: &str = "_delta_log/00000000000000000000.json";
pub(super) const LATER_LOG: &str = "_delta_log/00000000000000000001.json";
const REMOVE: &[u8] =
    br#"{"remove":{"path":"part.parquet","deletionTimestamp":0,"dataChange":true}}"#;

pub(super) fn binding() -> Binding {
    Binding {
        origin: "https://staging.example.invalid".into(),
        authorization_expires_at: Utc::now() + Duration::from_secs(60),
        tenant: "fixture-tenant".into(),
        workspace: "fixture-workspace".into(),
        table_id: "019b2345-789a-7000-8000-0123456789ab".parse().unwrap(),
        url: format!("s3://{BUCKET}/{PREFIX}"),
        region: "us-east-2".into(),
    }
}

fn session_body(url: &str, expiry: i64) -> Value {
    json!({
        "url": url,
        "expiration_time": expiry,
        "aws_temp_credentials": {
            "access_key_id": "fixture-access-key",
            "secret_access_key": "fixture-secret",
            "session_token": "fixture-session",
        },
    })
}

#[test]
fn accepts_only_a_complete_unexpired_session_for_the_exact_table() {
    let url = binding().url;
    let now = 1000;
    let valid = session_body(&url, now + 1000);
    let check = |body: Value| parse_session(body.to_string().as_bytes(), &url, now).err();
    assert_eq!(check(valid.clone()), None);
    assert_eq!(
        check(session_body(url.trim_end_matches('/'), now + 1)),
        Some("session_url_mismatch")
    );
    assert_eq!(
        check(session_body(&url, now)),
        Some("session_expiry_invalid")
    );
    assert_eq!(
        check(session_body(&url, now + TTL_SECONDS * 1000 + 1)),
        Some("session_expiry_invalid")
    );
    assert_eq!(
        check(json!({"decision": "allowed"})),
        Some("invalid_read_session")
    );
    let mut bad = valid;
    bad["aws_temp_credentials"]["session_token"] = json!("");
    assert_eq!(check(bad), Some("invalid_read_session"));
}

#[test]
fn rejects_missing_preflight_before_live_execution() {
    let args = [
        "run",
        "/nonexistent/catalog_sts_preflight",
        "a",
        "b",
        "c",
        "d",
    ]
    .map(OsString::from);
    assert_eq!(admit(&args).err(), Some("preflight_unavailable"));
    assert_eq!(admit(&args[1..]).err(), Some(USAGE));
}

#[derive(Debug)]
pub(super) struct FixtureS3 {
    log: Vec<u8>,
    parquet: Vec<u8>,
}

impl FixtureS3 {
    pub(super) fn new() -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![17, 25]))],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let parquet = writer.into_inner().unwrap();
        let log = [
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            json!({"metaData": {
                "id": binding().table_id,
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json!({"type": "struct", "fields": [
                    {"name": "amount", "type": "long", "nullable": false, "metadata": {}}
                ]}).to_string(),
                "partitionColumns": [],
                "configuration": {},
            }}),
            json!({"add": {
                "path": "part.parquet", "partitionValues": {}, "size": parquet.len(),
                "modificationTime": 0, "dataChange": true,
                "stats": "{\"numRecords\":2}",
            }}),
        ]
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes();
        Self { log, parquet }
    }

    pub(super) fn list_page(&self, logs: std::ops::Range<usize>, next: Option<&str>) -> Vec<u8> {
        let mut result = format!(
            "<ListBucketResult><IsTruncated>{}</IsTruncated>",
            next.is_some()
        );
        for (log, size) in &[(LOG, self.log.len()), (LATER_LOG, REMOVE.len())][logs] {
            result.push_str(&format!(
                "<Contents><Key>{PREFIX}{log}</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>fixture</ETag><Size>{size}</Size></Contents>"
            ));
        }
        if let Some(token) = next {
            result.push_str(&format!(
                "<NextContinuationToken>{token}</NextContinuationToken>"
            ));
        }
        result.push_str("</ListBucketResult>");
        result.into_bytes()
    }

    pub(super) fn serve(
        &self,
        request: &HttpRequest,
        key: &str,
    ) -> Result<HttpResponse, HttpError> {
        let mut response = http::Response::builder();
        let body = if key.is_empty() {
            let url = Url::parse(&request.uri().to_string()).unwrap();
            let log_prefix = format!("{PREFIX}_delta_log/");
            assert!(
                url.query_pairs()
                    .any(|(name, value)| name == "prefix" && value == log_prefix)
            );
            self.list_page(0..2, None)
        } else {
            let data: &[u8] = match key.strip_prefix(PREFIX) {
                Some(LOG) => &self.log,
                Some(LATER_LOG) => REMOVE,
                Some("part.parquet") => &self.parquet,
                _ => return Ok(response.status(404).body(Vec::new().into()).unwrap()),
            };
            response = response
                .header("last-modified", "Thu, 01 Jan 2026 00:00:00 GMT")
                .header("etag", "\"fixture\"");
            if let Some(range) = request.headers().get("range") {
                let (start, end) = range
                    .to_str()
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let start = if start.is_empty() {
                    data.len().saturating_sub(end.parse().unwrap())
                } else {
                    start.parse().unwrap()
                };
                let end = if end.is_empty() || range.to_str().unwrap().starts_with("bytes=-") {
                    data.len() - 1
                } else {
                    end.parse().unwrap()
                };
                response = response.status(206).header(
                    "content-range",
                    format!("bytes {start}-{end}/{}", data.len()),
                );
                data[start..=end].to_vec()
            } else if request.method() == Method::HEAD {
                return Ok(response
                    .header("content-length", data.len())
                    .body(Vec::new().into())
                    .unwrap());
            } else {
                data.to_vec()
            }
        };
        Ok(response
            .header("content-length", body.len())
            .body(body.into())
            .unwrap())
    }
}

#[async_trait::async_trait]
impl HttpService for FixtureS3 {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        assert_eq!(request.uri().host(), Some(HOST));
        assert_eq!(request.headers()["x-amz-security-token"], "fixture-session");
        let auth = request.headers()["authorization"].to_str().unwrap();
        assert!(auth.contains("Credential=fixture-access-key/"));
        assert!(auth.contains("/us-east-2/s3/"));
        let key = request.uri().path().trim_start_matches('/');
        self.serve(&request, key)
    }
}

#[tokio::test]
async fn pinned_sql_uses_signed_s3_log_and_data_reads_without_network() {
    let binding = binding();
    let now = Utc::now();
    let session = parse_session(
        session_body(&binding.url, now.timestamp_millis() + 60_000)
            .to_string()
            .as_bytes(),
        &binding.url,
        now.timestamp_millis(),
    )
    .unwrap_or_else(|reason| panic!("{reason}"));
    let reads = Arc::new(Reads::default());
    let store = direct_store(
        &binding,
        session.aws_temp_credentials,
        HttpClient::new(FixtureS3::new()),
        now + Duration::from_secs(60),
        reads.clone(),
    )
    .unwrap();
    let mut expected = Expected {
        delta_version: 0,
        row_count: 2,
        total_amount: 42,
    };
    query(store.clone(), &expected, &reads).await.unwrap();
    assert!(reads.log_list.load(Relaxed));
    assert!(reads.log_get.load(Relaxed));
    assert!(reads.data_get_during_execution.load(Relaxed));
    expected.total_amount = 43;
    assert_eq!(
        query(store.clone(), &expected, &reads).await,
        Err("fixture_aggregate_mismatch")
    );
    expected.delta_version = 2;
    assert_eq!(
        query(store, &expected, &reads).await,
        Err("delta_load_failed")
    );
}

#[tokio::test]
async fn rejects_out_of_scope_and_expired_requests_before_transport() {
    let mut scope = S3Transport {
        http: HttpClient::new(FixtureS3::new()),
        host: HOST.into(),
        prefix: PREFIX.into(),
        expires_at: Utc::now() + Duration::from_secs(60),
        reads: Arc::new(Reads::default()),
    };
    let request = |method, url: String| {
        http::Request::builder()
            .method(method)
            .uri(url)
            .body(HttpRequestBody::from(Vec::new()))
            .unwrap()
    };
    for (method, url) in [
        (Method::PUT, format!("https://{HOST}/{PREFIX}part.parquet")),
        (
            Method::GET,
            format!("https://other.example.invalid/{PREFIX}part.parquet"),
        ),
        (
            Method::GET,
            format!("https://{HOST}/{PREFIX}../table-sibling/part.parquet"),
        ),
        (Method::GET, format!("https://{HOST}/?list-type=2")),
    ] {
        assert!(scope.call(request(method, url)).await.is_err());
    }
    scope.expires_at = Utc::now();
    assert!(
        scope
            .call(request(
                Method::GET,
                format!("https://{HOST}/{PREFIX}part.parquet")
            ))
            .await
            .is_err()
    );
    assert!(!scope.reads.data_get_during_execution.load(Relaxed));
}
