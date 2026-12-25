use super::*;
use crate::tests::binding;
use futures::stream;
use http_body_util::{BodyExt, Full, StreamBody, combinators::BoxBody};
use hyper::body::{Bytes, Frame, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::convert::Infallible;
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::AtomicUsize;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::{
    ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};

pub(super) const STAGING_HOST: &str = "staging.example.invalid";
const READ_WIRE: &str =
    include_str!("../../../crates/arco-uc/tests/fixtures/catalog-sts-read-response.json");

fn hash(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[test]
#[ignore = "requires the compiled catalog_sts_preflight example"]
fn hands_off_actual_pinned_preflight_receipt() {
    let binary = PathBuf::from(std::env::var_os("ARCO_STS_PREFLIGHT_BIN").unwrap());
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path();
    let scope = binding();
    let role = "arn:aws:iam::111122223333:role/fixture-reader";
    let binding_bytes = json!({
        "tenant": scope.tenant, "workspace": scope.workspace, "table_id": scope.table_id,
        "url": scope.url, "region": scope.region, "role_arn": role,
        "external_location_id": "location", "storage_credential_id": "credential",
        "max_ttl_seconds": 900,
    })
    .to_string();
    let target = json!({
        "environment": "staging", "origin": scope.origin, "deployment_id": "fixture",
        "source_commit": "a".repeat(40), "artifact_sha256": "b".repeat(64),
        "effective_config_sha256": "c".repeat(64), "binding_sha256": hash(&binding_bytes),
    });
    let bucket = "arco-test-fixtures";
    let approval = json!({
        "schema_version": 1, "authorized_action": "catalog_sts_staging_qualification",
        "authorization_id": "019b2345-789a-7000-8000-0123456789ac",
        "expires_at": Utc::now() + Duration::from_secs(3600),
        "target": target, "approved_reader_role_arn": role,
        "fixture": {
            "table_id": scope.table_id, "bucket": bucket,
            "sibling_url": format!("s3://{bucket}/arco-qualification/catalog-sts/{}/table-sibling/", scope.table_id),
            "expected_delta_version": 3, "expected_row_count": 2, "expected_total_amount": 42,
        },
    });
    let approval_bytes = approval.to_string();
    let target_bytes = target.to_string();
    let digest = hash(&approval_bytes);
    let approval_path = folder.join("approval.json");
    let target_path = folder.join("observed.json");
    let binding_path = folder.join("binding.json");
    fs::write(&approval_path, &approval_bytes).unwrap();
    fs::write(&target_path, &target_bytes).unwrap();
    fs::write(&binding_path, &binding_bytes).unwrap();
    let args = [
        OsString::from("run"),
        binary.into_os_string(),
        approval_path.clone().into_os_string(),
        OsString::from(&digest),
        target_path.clone().into_os_string(),
        binding_path.clone().into_os_string(),
    ];
    let admitted = admit(&args).unwrap();
    assert_eq!(admitted.admitted_read.origin, scope.origin);
    assert_eq!(admitted.admitted_read.table_id, scope.table_id);
    assert_eq!(admitted.admitted_read.tenant, scope.tenant);
    assert_eq!(admitted.admitted_read.workspace, scope.workspace);
    assert_eq!(admitted.admitted_read.region, scope.region);
    assert_eq!(admitted.admitted_read.url, scope.url);
    assert_eq!(admitted.approval_sha256, digest);
    assert_eq!(admitted.observed_target_sha256, hash(&target_bytes));
    assert_eq!(admitted.binding_sha256, hash(&binding_bytes));
    assert_eq!(admitted.expected_read.delta_version, 3);
    assert_eq!(admitted.expected_read.row_count, 2);
    assert_eq!(admitted.expected_read.total_amount, 42);

    let receipt = Command::new(&args[1])
        .arg("preflight")
        .args(&args[2..])
        .output()
        .unwrap();
    assert!(receipt.status.success());
    assert_eq!(
        parse_admission(&receipt.stdout, OsStr::new(&"0".repeat(64))).err(),
        Some("invalid_preflight_receipt")
    );
    assert_eq!(
        parse_admission(b"{", OsStr::new(&digest)).err(),
        Some("invalid_preflight_receipt")
    );
    let mut invalid: Value = serde_json::from_slice(&receipt.stdout).unwrap();
    invalid["admitted_read"]["origin"] = json!("https://staging.example.invalid/other");
    assert_eq!(
        parse_admission(invalid.to_string().as_bytes(), OsStr::new(&digest)).err(),
        Some("invalid_admitted_origin")
    );
    invalid.as_object_mut().unwrap().remove("expected_read");
    assert_eq!(
        parse_admission(invalid.to_string().as_bytes(), OsStr::new(&digest)).err(),
        Some("invalid_preflight_receipt")
    );

    let mut changed_target = target;
    changed_target["origin"] = json!("https://other.example.invalid");
    fs::write(&target_path, changed_target.to_string()).unwrap();
    assert_eq!(admit(&args).err(), Some("preflight_rejected"));
    fs::write(&target_path, target_bytes).unwrap();
    fs::write(&binding_path, format!("{binding_bytes}\n")).unwrap();
    assert_eq!(admit(&args).err(), Some("preflight_rejected"));
    fs::write(&binding_path, binding_bytes).unwrap();
    for field in [
        "expected_delta_version",
        "expected_row_count",
        "expected_total_amount",
    ] {
        let mut changed = approval.clone();
        changed["fixture"][field] = json!(99);
        fs::write(&approval_path, changed.to_string()).unwrap();
        assert_eq!(admit(&args).err(), Some("preflight_rejected"), "{field}");
    }
}

fn openssl(dir: &FsPath, args: &[&str]) {
    let result = Command::new("openssl")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "fixture certificate generation failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}

pub(super) fn tls_fixture(dir: &FsPath) -> (TlsAcceptor, reqwest::Certificate) {
    openssl(
        dir,
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=Catalog proof test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
        ],
    );
    openssl(
        dir,
        &[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=staging.example.invalid",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
        ],
    );
    fs::write(
        dir.join("server.ext"),
        format!("subjectAltName=DNS:{STAGING_HOST}\nextendedKeyUsage=serverAuth\n"),
    )
    .unwrap();
    openssl(
        dir,
        &[
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-set_serial",
            "1",
            "-days",
            "1",
            "-extfile",
            "server.ext",
            "-out",
            "server.pem",
        ],
    );
    let cert = CertificateDer::from_pem_file(dir.join("server.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_file(dir.join("server.key")).unwrap();
    let tls = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    let ca = reqwest::Certificate::from_pem(&fs::read(dir.join("ca.pem")).unwrap()).unwrap();
    (TlsAcceptor::from(Arc::new(tls)), ca)
}

type TestBody = BoxBody<Bytes, Infallible>;

async fn fixture_response(
    request: http::Request<Incoming>,
    calls: Arc<AtomicUsize>,
    table_id: Uuid,
) -> Result<http::Response<TestBody>, Infallible> {
    calls.fetch_add(1, Relaxed);
    assert_eq!(request.method(), Method::POST);
    assert_eq!(request.uri().path_and_query().unwrap().as_str(), READ_PATH);
    assert_eq!(request.headers()["authorization"], "Bearer fixture-bearer");
    assert_eq!(request.headers()["content-type"], "application/json");
    assert_eq!(request.headers()["x-tenant-id"], "fixture-tenant");
    assert_eq!(request.headers()["x-workspace-id"], "fixture-workspace");
    let request_id = request.headers()["x-request-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let body = request.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "table_id": table_id, "operation": "READ", "requested_ttl_seconds": 900,
        })
    );

    let mut response = http::Response::builder().header("content-type", "application/json");
    if request_id != "missing-id" {
        response = response.header(
            "x-request-id",
            if request_id == "wrong-id" {
                "some-other-id"
            } else {
                &request_id
            },
        );
    }
    if request_id != "cacheable" {
        response = response.header("cache-control", "no-store");
    }
    let mut body: Value = serde_json::from_str(READ_WIRE).unwrap();
    body["expiration_time"] = json!(Utc::now().timestamp_millis() + 60_000);
    let bytes = Bytes::from(body.to_string());
    let (response, body) = match request_id.as_str() {
        "redirect" => (
            response.status(307).header("location", "/unexpected"),
            Full::new(bytes).boxed(),
        ),
        "denied" => (response.status(403), Full::new(bytes).boxed()),
        "duplicate-cache" => (
            response.header("cache-control", "private"),
            Full::new(bytes).boxed(),
        ),
        "oversized" => (
            response,
            Full::new(Bytes::from(vec![b'x'; INPUT_LIMIT + 1])).boxed(),
        ),
        "oversized-stream" => (
            response,
            StreamBody::new(stream::iter([
                Ok(Frame::data(Bytes::from(vec![b'x'; INPUT_LIMIT]))),
                Ok(Frame::data(Bytes::from_static(b"x"))),
            ]))
            .boxed(),
        ),
        "slow-body" => (
            response,
            StreamBody::new(stream::once(async move {
                tokio::time::sleep(Duration::from_secs(6)).await;
                Ok(Frame::data(bytes))
            }))
            .boxed(),
        ),
        _ => (response, Full::new(bytes).boxed()),
    };
    Ok(response.body(body).unwrap())
}

#[tokio::test]
async fn credential_client_checks_the_arco_wire_over_verified_loopback_tls() {
    let dir = tempfile::tempdir().unwrap();
    let (tls, ca) = tls_fixture(dir.path());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut scope = binding();
    scope.origin = format!("https://{STAGING_HOST}:{}", addr.port());
    scope.url = serde_json::from_str::<Value>(READ_WIRE).unwrap()["url"]
        .as_str()
        .unwrap()
        .to_owned();
    let table_id = scope.table_id;
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let server = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let tls = tls.clone();
            let observed = observed.clone();
            tokio::spawn(async move {
                let socket = tls.accept(socket).await.unwrap();
                let service = service_fn(move |request| {
                    fixture_response(request, observed.clone(), table_id)
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    });
    let client = client_builder()
        .add_root_certificate(ca)
        .resolve(STAGING_HOST, addr)
        .build()
        .unwrap();
    let session = vend(&client, &scope, "fixture-bearer", "good")
        .await
        .unwrap_or_else(|reason| panic!("{reason}"));
    assert_eq!(session.url, scope.url);

    for (request_id, expected) in [
        ("denied", "read_request_rejected"),
        ("redirect", "read_request_rejected"),
        ("missing-id", "read_response_headers_invalid"),
        ("wrong-id", "read_response_headers_invalid"),
        ("cacheable", "read_response_headers_invalid"),
        ("duplicate-cache", "read_response_headers_invalid"),
        ("oversized", "read_response_too_large"),
        ("oversized-stream", "read_response_too_large"),
    ] {
        let before = calls.load(Relaxed);
        assert_eq!(
            vend(&client, &scope, "fixture-bearer", request_id)
                .await
                .err(),
            Some(expected),
            "{request_id}"
        );
        assert_eq!(calls.load(Relaxed), before + 1, "{request_id}");
    }

    let origin = scope.origin.clone();
    let before = calls.load(Relaxed);
    scope.origin = format!("{origin}/unexpected");
    assert_eq!(
        vend(&client, &scope, "fixture-bearer", "wrong-origin")
            .await
            .err(),
        Some("invalid_admitted_origin")
    );
    assert_eq!(calls.load(Relaxed), before);
    scope.origin = origin;
    scope.authorization_expires_at = Utc::now() + Duration::from_secs(1);
    let started = tokio::time::Instant::now();
    assert_eq!(
        vend(&client, &scope, "fixture-bearer", "slow-body")
            .await
            .err(),
        Some("operator_authorization_expired")
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(calls.load(Relaxed), before + 1);
    scope.authorization_expires_at = Utc::now() - Duration::from_secs(1);
    assert_eq!(
        vend(&client, &scope, "fixture-bearer", "expired")
            .await
            .err(),
        Some("operator_authorization_expired")
    );
    assert_eq!(calls.load(Relaxed), before + 1);
    server.abort();
}
