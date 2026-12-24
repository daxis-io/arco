//! Loopback proof of the production exact-incarnation S3 adapter.

use std::time::Duration;

use arco_core::Error;
use arco_core::storage::StorageBackend;
use object_store::ClientOptions;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use reqwest::Url;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::{
    ExactDeleteOutcome, S3ObjectIncarnation, S3StorageBackend, build_s3_clients,
    reaches_regional_s3,
};

use super::read_request;

const BUCKET: &str = "proof";
const PIN_KEY: &str = "pins/synthetic.json";
const PIN_PATH: &str = "/proof/pins/synthetic.json";
const PIN_BYTES: &str = r#"{"hold":"synthetic"}"#;
const ETAG: &str = "\"same-etag\"";
const REGION: &str = "us-east-1";
const IO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
enum DeleteReply {
    Confirmed,
    Timeout,
    ServiceUnavailable,
    Redirect,
    MismatchedVersion,
}

async fn read_pin(backend: &S3StorageBackend, version: &str) -> S3ObjectIncarnation {
    let (bytes, target) = backend
        .read_exact_incarnation(PIN_KEY, PIN_BYTES.len())
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), PIN_BYTES.as_bytes());
    assert_eq!(target.version, version);
    target
}

struct Observed {
    requests: Vec<String>,
    versions: Vec<Option<&'static str>>,
}

async fn start_fixture(
    initial_version: Option<&'static str>,
    delete_reply: DeleteReply,
) -> (
    S3StorageBackend,
    AmazonS3Builder,
    oneshot::Sender<()>,
    JoinHandle<Observed>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let builder = AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region(REGION)
        .with_endpoint(&endpoint)
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key")
        .with_token("test-session-token")
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(Duration::from_secs(2))
                // Bypass ambient proxy settings for the normal client too.
                .with_proxy_url(&endpoint)
                .with_proxy_excludes("127.0.0.1"),
        );
    let backend = loopback_backend(&builder);
    let (stop, mut done) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut versions = vec![initial_version];
        let mut requests = Vec::new();
        let mut withheld_reply = None;
        loop {
            let (mut socket, _) = tokio::select! {
                biased;
                connection = listener.accept() => connection.unwrap(),
                _ = &mut done => break,
            };
            let request = timeout(IO_TIMEOUT, read_request(&mut socket))
                .await
                .unwrap()
                .unwrap();
            let line = request.lines().next().unwrap().to_owned();
            requests.push(line.clone());
            let mut parts = line.split_whitespace();
            let (method, target) = (parts.next().unwrap(), parts.next().unwrap());
            if method == "GET"
                && target == PIN_PATH
                && let Some(current) = versions.last()
            {
                let header =
                    current.map_or_else(String::new, |v| format!("x-amz-version-id: {v}\r\n"));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {ETAG}\r\n\
                     Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n{header}\
                     Connection: close\r\n\r\n{PIN_BYTES}",
                    PIN_BYTES.len()
                );
                if requests.len() == 1 {
                    // Install the replacement before the client can act on the read.
                    versions.push(Some("v2"));
                }
                socket.write_all(response.as_bytes()).await.unwrap();
            } else if method == "DELETE" && target.starts_with(&format!("{PIN_PATH}?")) {
                let version = exact_delete_version(&endpoint, target, &request);
                versions.retain(|id| *id != Some(version.as_str()));
                let response = match delete_reply {
                    DeleteReply::Timeout if withheld_reply.is_none() => {
                        withheld_reply = Some(socket);
                        continue;
                    }
                    DeleteReply::Confirmed | DeleteReply::Timeout => {
                        format!("204 No Content\r\nx-amz-version-id: {version}")
                    }
                    DeleteReply::ServiceUnavailable => "503 Service Unavailable".into(),
                    DeleteReply::Redirect => {
                        format!("307 Temporary Redirect\r\nLocation: {endpoint}{target}")
                    }
                    DeleteReply::MismatchedVersion => {
                        "204 No Content\r\nx-amz-version-id: v2".into()
                    }
                };
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {response}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            } else if method == "DELETE" && target == PIN_PATH {
                socket
                    .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            } else {
                socket
                    .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            }
            socket.shutdown().await.unwrap();
        }
        Observed { requests, versions }
    });
    (backend, builder, stop, server)
}

fn exact_delete_version(endpoint: &str, target: &str, request: &str) -> String {
    let url = Url::parse(&format!("{endpoint}{target}")).unwrap();
    let mut query = url.query_pairs();
    let (name, version) = query.next().unwrap();
    assert_eq!(name, "versionId");
    assert!(query.next().is_none());
    assert!(request.lines().any(|header| {
        header
            .to_ascii_lowercase()
            .starts_with("authorization: aws4-hmac-sha256 credential=test-access-key/")
    }));
    assert!(
        request.lines().any(|header| {
            header.eq_ignore_ascii_case("x-amz-security-token: test-session-token")
        })
    );
    version.into_owned()
}

fn loopback_backend(builder: &AmazonS3Builder) -> S3StorageBackend {
    // Loopback supplies the endpoint exception only. The production bounded read,
    // target validation, configured signing, transport, and outcome mapping run below.
    assert!(!reaches_regional_s3(BUCKET, builder));
    let (s3, conditional) = build_s3_clients(builder.clone(), builder.clone(), BUCKET).unwrap();
    let mut backend = S3StorageBackend::from_clients(BUCKET, s3, conditional.clone(), false);
    backend.exact_delete_client = Some(conditional);
    backend
}

#[tokio::test]
async fn replacement_survives_exact_delete() {
    let (backend, _, stop, server) = start_fixture(Some("v1"), DeleteReply::Confirmed).await;
    let meta = read_pin(&backend, "v1").await;
    assert_eq!(
        backend
            .clone()
            .delete_exact_incarnation(&meta)
            .await
            .unwrap(),
        ExactDeleteOutcome::Confirmed
    );
    read_pin(&backend, "v2").await;

    stop.send(()).unwrap();
    let observed = server.await.unwrap();
    assert_eq!(
        observed.requests,
        [
            "GET /proof/pins/synthetic.json HTTP/1.1",
            "DELETE /proof/pins/synthetic.json?versionId=v1 HTTP/1.1",
            "GET /proof/pins/synthetic.json HTTP/1.1",
        ]
    );
    assert_eq!(observed.versions, [Some("v2")]);
}

#[tokio::test]
async fn version_query_is_encoded_as_one_parameter() {
    let (backend, _, stop, server) = start_fixture(Some("v1+/=%&"), DeleteReply::Confirmed).await;
    let target = read_pin(&backend, "v1+/=%&").await;
    assert_eq!(
        backend.delete_exact_incarnation(&target).await.unwrap(),
        ExactDeleteOutcome::Confirmed
    );
    stop.send(()).unwrap();
    let observed = server.await.unwrap();
    assert_eq!(
        observed.requests,
        [
            "GET /proof/pins/synthetic.json HTTP/1.1",
            "DELETE /proof/pins/synthetic.json?versionId=v1%2B%2F%3D%25%26 HTTP/1.1",
        ]
    );
    assert_eq!(observed.versions, [Some("v2")]);
}

#[tokio::test]
async fn unconfirmed_exact_delete_is_sent_once() {
    for reply in [
        DeleteReply::Timeout,
        DeleteReply::ServiceUnavailable,
        DeleteReply::Redirect,
        DeleteReply::MismatchedVersion,
    ] {
        let (backend, _, stop, server) = start_fixture(Some("v1"), reply).await;
        let target = read_pin(&backend, "v1").await;
        assert_eq!(
            timeout(IO_TIMEOUT, backend.delete_exact_incarnation(&target))
                .await
                .unwrap()
                .unwrap(),
            ExactDeleteOutcome::Indeterminate
        );

        stop.send(()).unwrap();
        let observed = server.await.unwrap();
        assert_eq!(
            observed.requests,
            [
                "GET /proof/pins/synthetic.json HTTP/1.1",
                "DELETE /proof/pins/synthetic.json?versionId=v1 HTTP/1.1",
            ]
        );
        assert_eq!(observed.versions, [Some("v2")]);
    }
}

#[tokio::test]
async fn unusable_version_is_refused_before_delete_dispatch() {
    for initial_version in [None, Some(""), Some("null")] {
        let (backend, _, stop, server) =
            start_fixture(initial_version, DeleteReply::Confirmed).await;
        assert!(matches!(
            backend
                .read_exact_incarnation(PIN_KEY, PIN_BYTES.len())
                .await,
            Err(Error::InvalidInput(_))
        ));

        stop.send(()).unwrap();
        let observed = server.await.unwrap();
        assert_eq!(
            observed.requests,
            ["GET /proof/pins/synthetic.json HTTP/1.1"]
        );
        assert_eq!(observed.versions, [initial_version, Some("v2")]);
    }
}

#[tokio::test]
async fn foreign_authority_and_unsupported_profiles_send_no_delete() {
    let (backend, builder, stop, server) = start_fixture(Some("v1"), DeleteReply::Confirmed).await;
    let target = read_pin(&backend, "v1").await;
    assert!(matches!(
        loopback_backend(&builder)
            .delete_exact_incarnation(&target)
            .await,
        Err(Error::InvalidInput(_))
    ));
    let endpoint = builder
        .get_config_value(&AmazonS3ConfigKey::Endpoint)
        .unwrap();
    let only_s3_specific = AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region(REGION)
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key")
        .with_allow_http(true)
        .with_config(AmazonS3ConfigKey::S3Endpoint, endpoint);
    for profile in [
        builder.clone(),
        only_s3_specific.clone(),
        only_s3_specific.with_config(AmazonS3ConfigKey::S3Endpoint, ""),
        builder
            .clone()
            .with_endpoint("https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com")
            .with_region("auto"),
        builder.clone().with_skip_signature(true),
    ] {
        let unsupported = S3StorageBackend::from_builder(BUCKET, profile).unwrap();
        assert!(matches!(
            unsupported.delete_exact_incarnation(&target).await,
            Err(Error::UnsupportedOperation { .. })
        ));
        assert!(matches!(
            unsupported
                .read_exact_incarnation(PIN_KEY, PIN_BYTES.len())
                .await,
            Err(Error::UnsupportedOperation { .. })
        ));
    }

    stop.send(()).unwrap();
    assert_eq!(
        server.await.unwrap().requests,
        ["GET /proof/pins/synthetic.json HTTP/1.1"]
    );
}

#[test]
fn exact_delete_requires_the_standard_signed_general_purpose_profile() {
    let aws = AmazonS3Builder::new()
        .with_region(REGION)
        .with_bucket_name(BUCKET);
    assert!(reaches_regional_s3(BUCKET, &aws));
    assert!(!reaches_regional_s3(
        BUCKET,
        &aws.clone().with_skip_signature(true)
    ));
    assert!(!reaches_regional_s3(
        BUCKET,
        &aws.clone().with_s3_express(true)
    ));
    assert!(!reaches_regional_s3(
        BUCKET,
        &aws.clone().with_region("auto")
    ));
    for bucket in [
        "proof--usw2-az1--x-s3",
        "proof--usw2-az1--xa-s3",
        "proof-s3alias",
        "proof.mrap",
        "proof--table-s3",
        "proof--ol-s3",
    ] {
        assert!(!reaches_regional_s3(bucket, &aws));
    }
}

#[tokio::test]
async fn legacy_delete_still_sends_only_the_key() {
    let (backend, _, stop, server) = start_fixture(Some("v1"), DeleteReply::Confirmed).await;
    backend.delete(PIN_KEY).await.unwrap();
    stop.send(()).unwrap();
    assert_eq!(
        server.await.unwrap().requests,
        ["DELETE /proof/pins/synthetic.json HTTP/1.1"]
    );
}
