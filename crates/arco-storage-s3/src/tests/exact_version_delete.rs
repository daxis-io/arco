//! Loopback characterization of a test-only delete candidate. Production S3
//! deletion is key-only. Provider versioning and Catalog recovery are separate gates.

use std::time::Duration;

use arco_storage_object_store::no_automatic_request_retries;
use object_store::aws::{AmazonS3, AmazonS3Builder, AwsAuthorizer, AwsCredential};
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore};
use reqwest::{Client, StatusCode, Url};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::read_request;

const BUCKET: &str = "proof";
const PIN_KEY: &str = "pins/synthetic.json";
const PIN_PATH: &str = "/proof/pins/synthetic.json";
const PIN_BYTES: &str = r#"{"hold":"synthetic"}"#;
const ETAG: &str = "\"same-etag\"";
const REGION: &str = "us-east-1";
const IO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Eq)]
enum DeleteOutcome {
    RejectedVersion,
    Confirmed,
    Indeterminate,
}

struct Candidate {
    store: AmazonS3,
    url: Url,
    credential: AwsCredential,
}

impl Candidate {
    async fn delete_once(&self, version: Option<&str>) -> DeleteOutcome {
        let Some(version) = version.filter(|v| !v.is_empty() && *v != "null") else {
            return DeleteOutcome::RejectedVersion;
        };

        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(IO_TIMEOUT)
            .build()
            .unwrap();
        let mut request = client
            .delete(self.url.clone())
            .query(&[("versionId", version)])
            .build()
            .unwrap();
        AwsAuthorizer::new(&self.credential, "s3", REGION).authorize(&mut request, None);

        match client.execute(request).await {
            Ok(response) if response.status() == StatusCode::NO_CONTENT => DeleteOutcome::Confirmed,
            _ => DeleteOutcome::Indeterminate,
        }
    }

    async fn read_pin(&self) -> Option<String> {
        let reply = self.store.get(&Path::from(PIN_KEY)).await.unwrap();
        assert_eq!(reply.meta.e_tag.as_deref(), Some(ETAG));
        let version = reply.meta.version.clone();
        assert_eq!(reply.bytes().await.unwrap().as_ref(), PIN_BYTES.as_bytes());
        version
    }
}

struct Observed {
    requests: Vec<String>,
    versions: Vec<Option<&'static str>>,
}

async fn start_fixture(
    initial_version: Option<&'static str>,
    lose_reply: bool,
) -> (Candidate, oneshot::Sender<()>, JoinHandle<Observed>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let credential = AwsCredential {
        key_id: "test-access-key".into(),
        secret_key: "test-secret-key".into(),
        token: None,
    };
    let store = AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region(REGION)
        .with_endpoint(&endpoint)
        .with_access_key_id(&credential.key_id)
        .with_secret_access_key(&credential.secret_key)
        .with_retry(no_automatic_request_retries())
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(IO_TIMEOUT)
                .with_no_redirects()
                // Bypass ambient proxy settings even when the test runs outside CI.
                .with_proxy_url(&endpoint)
                .with_proxy_excludes("127.0.0.1"),
        )
        .build()
        .unwrap();
    let url = Url::parse(&format!("{endpoint}{PIN_PATH}")).unwrap();
    let (stop, mut done) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut versions = vec![initial_version];
        let mut requests = Vec::new();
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
            } else if method == "DELETE"
                && let Some((PIN_PATH, query)) = target.split_once('?')
                && let Some(version) = query.strip_prefix("versionId=")
            {
                versions.retain(|id| *id != Some(version));
                // Apply the first DELETE even if its response is lost.
                if !lose_reply || requests.len() != 2 {
                    socket
                        .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                        .await
                        .unwrap();
                }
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
    (
        Candidate {
            store,
            url,
            credential,
        },
        stop,
        server,
    )
}

#[tokio::test]
async fn replacement_survives_exact_delete() {
    let (candidate, stop, server) = start_fixture(Some("v1"), false).await;
    let version = candidate.read_pin().await;
    assert_eq!(version.as_deref(), Some("v1"));
    assert_eq!(
        candidate.delete_once(version.as_deref()).await,
        DeleteOutcome::Confirmed
    );
    assert_eq!(candidate.read_pin().await.as_deref(), Some("v2"));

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
async fn lost_delete_reply_is_indeterminate_and_sent_once() {
    let (candidate, stop, server) = start_fixture(Some("v1"), true).await;
    let version = candidate.read_pin().await;
    assert_eq!(version.as_deref(), Some("v1"));
    assert_eq!(
        candidate.delete_once(version.as_deref()).await,
        DeleteOutcome::Indeterminate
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

#[tokio::test]
async fn unusable_version_is_refused_before_delete_dispatch() {
    for initial_version in [None, Some(""), Some("null")] {
        let (candidate, stop, server) = start_fixture(initial_version, false).await;
        let version = candidate.read_pin().await;
        assert_eq!(version.as_deref(), initial_version);
        assert_eq!(
            candidate.delete_once(version.as_deref()).await,
            DeleteOutcome::RejectedVersion
        );

        stop.send(()).unwrap();
        let observed = server.await.unwrap();
        assert_eq!(
            observed.requests,
            ["GET /proof/pins/synthetic.json HTTP/1.1"]
        );
        assert_eq!(observed.versions, [initial_version, Some("v2")]);
    }
}
