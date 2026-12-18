//! Loopback proof of the production exact-key version-history observation.
//!
//! The production signer, transport, bounded response reader, parser and
//! refusal policy all run. Only the endpoint is replaced by a loopback server.

use std::fmt::Write as _;

use arco_core::storage::StorageBackend;
use object_store::aws::AmazonS3Builder;
use reqwest::Url;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::{S3SoleCurrentVersion, S3StorageBackend, S3VersionHistoryRefusal};

use super::exact_version_delete::{BUCKET, IO_TIMEOUT, REGION, loopback_backend};
use super::read_request;

const KEY: &str = "pins/selector.json";
const UNUSUAL_KEY: &str = "pins/sp ace+plus&amp=$,;:@!'()x.json";
const BODY: &str = r#"{"hold":"synthetic"}"#;
const MAX_KEYS: usize = 32;
const BODY_CAP: usize = 256 * 1024;

type Outcome = Result<S3SoleCurrentVersion, S3VersionHistoryRefusal>;

/// What the loopback provider answers to the version listing.
enum Reply {
    Body(String),
    Bytes(Vec<u8>),
    Status(u16),
    Redirect,
    DeclaredOversize,
    StreamedOversize,
    Withhold,
}

/// One scripted entry of a version listing.
#[derive(Clone, Copy)]
enum Entry {
    Version(&'static str, &'static str, bool),
    Marker(&'static str, &'static str, bool),
    NoId(&'static str),
}

/// S3 `encoding-type=url`: unreserved bytes and `/` stay, space is `+`, the rest `%XX`.
fn url_encode(raw: &str) -> String {
    let mut out = String::new();
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(char::from(byte));
            }
            b' ' => out.push('+'),
            _ => write!(out, "%{byte:02X}").unwrap(),
        }
    }
    out
}

fn entry_xml(entry: Entry) -> String {
    match entry {
        Entry::Version(key, id, latest) => format!(
            "<Version><Key>{}</Key><VersionId>{id}</VersionId><IsLatest>{latest}</IsLatest>\
             <LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;e&quot;</ETag>\
             <Size>20</Size><Owner><ID>o</ID></Owner><StorageClass>STANDARD</StorageClass></Version>",
            url_encode(key)
        ),
        Entry::Marker(key, id, latest) => format!(
            "<DeleteMarker><Owner><ID>o</ID></Owner><Key>{}</Key><VersionId>{id}</VersionId>\
             <IsLatest>{latest}</IsLatest><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
             </DeleteMarker>",
            url_encode(key)
        ),
        Entry::NoId(key) => format!(
            "<Version><Key>{}</Key><IsLatest>true</IsLatest></Version>",
            url_encode(key)
        ),
    }
}

fn listing(prefix: &str, truncated: bool, entries: &[Entry]) -> String {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    write!(
        xml,
        "<Name>{BUCKET}</Name><Prefix>{}</Prefix><KeyMarker></KeyMarker>\
         <VersionIdMarker></VersionIdMarker><MaxKeys>{MAX_KEYS}</MaxKeys>\
         <EncodingType>url</EncodingType><IsTruncated>{truncated}</IsTruncated>",
        url_encode(prefix)
    )
    .unwrap();
    if truncated {
        xml.push_str(
            "<NextKeyMarker>x</NextKeyMarker><NextVersionIdMarker>y</NextVersionIdMarker>",
        );
    }
    for entry in entries {
        xml.push_str(&entry_xml(*entry));
    }
    xml.push_str("</ListVersionsResult>");
    xml
}

fn valid(key: &'static str, held: &'static str) -> String {
    listing(key, false, &[Entry::Version(key, held, true)])
}

struct Run {
    outcome: Outcome,
    requests: Vec<String>,
}

async fn answer_listing(socket: &mut TcpStream, reply: &Reply, endpoint: &str, target: &str) {
    match reply {
        Reply::Withhold => {}
        Reply::Body(xml) => {
            let preamble = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n",
                xml.len()
            );
            let _ = socket.write_all(preamble.as_bytes()).await;
            let _ = socket.write_all(xml.as_bytes()).await;
        }
        Reply::Bytes(bytes) => {
            let preamble = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                bytes.len()
            );
            let _ = socket.write_all(preamble.as_bytes()).await;
            let _ = socket.write_all(bytes).await;
        }
        Reply::Status(code) => {
            let _ = socket
                .write_all(
                    format!("HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await;
        }
        Reply::Redirect => {
            let _ = socket
                .write_all(
                    format!(
                        "HTTP/1.1 307 Temporary Redirect\r\nLocation: {endpoint}{target}\r\n\
                         Content-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await;
        }
        Reply::DeclaredOversize => {
            let preamble = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                BODY_CAP + 1
            );
            let _ = socket.write_all(preamble.as_bytes()).await;
        }
        Reply::StreamedOversize => {
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
                .await;
            let _ = socket.write_all(&vec![b' '; BODY_CAP + 1]).await;
        }
    }
}

fn start_server(
    held: &'static str,
    reply: Reply,
) -> (
    S3StorageBackend,
    oneshot::Sender<()>,
    JoinHandle<Vec<String>>,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let listener = TcpListener::from_std(listener).unwrap();
    let builder = AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region(REGION)
        .with_endpoint(&endpoint)
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key")
        .with_token("test-session-token")
        .with_client_options(
            object_store::ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(std::time::Duration::from_secs(2))
                .with_proxy_url(&endpoint)
                .with_proxy_excludes("127.0.0.1"),
        );
    let backend = loopback_backend(&builder);
    let (stop, mut done) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        let mut withheld = Vec::new();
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
            let target = line.split_whitespace().nth(1).unwrap().to_owned();
            requests.push(request);
            if line.starts_with("GET ") && target.starts_with(&format!("/{BUCKET}?")) {
                if matches!(reply, Reply::Withhold) {
                    withheld.push(socket);
                    continue;
                }
                answer_listing(&mut socket, &reply, &endpoint, &target).await;
            } else if line.starts_with("GET ") {
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"e\"\r\n\
                     Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\
                     x-amz-version-id: {held}\r\nConnection: close\r\n\r\n{BODY}",
                    BODY.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            } else {
                socket
                    .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            }
            let _ = socket.shutdown().await;
        }
        drop(withheld);
        requests
    });
    (backend, stop, server)
}

async fn observe(key: &'static str, held: &'static str, reply: Reply) -> Run {
    let (backend, stop, server) = start_server(held, reply);
    let (_, target) = backend
        .read_exact_incarnation(key, BODY.len())
        .await
        .unwrap();
    let outcome = timeout(IO_TIMEOUT, backend.attest_sole_current_version(&target))
        .await
        .unwrap();
    stop.send(()).unwrap();
    Run {
        outcome,
        requests: server.await.unwrap(),
    }
}

fn list_requests(run: &Run) -> Vec<&String> {
    run.requests
        .iter()
        .filter(|request| request.starts_with(&format!("GET /{BUCKET}?")))
        .collect()
}

fn refusal(run: &Run) -> &S3VersionHistoryRefusal {
    run.outcome.as_ref().unwrap_err()
}

/// Nothing but one object read and at most one listing may leave the adapter.
fn assert_read_only(run: &Run) {
    assert!(
        run.requests
            .iter()
            .all(|request| request.starts_with("GET ")),
        "{:?}",
        run.requests
    );
    assert!(list_requests(run).len() <= 1);
}

#[tokio::test]
async fn sole_current_version_is_attested_by_one_signed_exact_prefix_request() {
    let run = observe(KEY, "v1", Reply::Body(valid(KEY, "v1"))).await;
    let evidence = run.outcome.as_ref().unwrap();
    assert_eq!((evidence.key(), evidence.version()), (KEY, "v1"));
    assert_read_only(&run);

    let lists = list_requests(&run);
    assert_eq!(lists.len(), 1);
    let request = lists[0];
    let target = request
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    let url = Url::parse(&format!("http://loopback{target}")).unwrap();
    assert_eq!(url.path(), format!("/{BUCKET}"));
    let mut query: Vec<_> = url
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    query.sort();
    let expected = [
        ("encoding-type", "url"),
        ("max-keys", "32"),
        ("prefix", KEY),
        ("versions", ""),
    ]
    .map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(query, expected);

    let authorization = request
        .lines()
        .find(|line| line.to_ascii_lowercase().starts_with("authorization:"))
        .unwrap()
        .to_ascii_lowercase();
    assert!(authorization.contains("aws4-hmac-sha256 credential=test-access-key/"));
    assert!(authorization.contains("/us-east-1/s3/aws4_request"));
    assert!(authorization.contains("x-amz-security-token"));
    assert!(authorization.contains("signature="));
    assert!(
        request
            .lines()
            .any(|line| line.eq_ignore_ascii_case("x-amz-security-token: test-session-token"))
    );
}

#[tokio::test]
async fn neighbouring_prefix_keys_are_ignored_but_never_substituted() {
    let neighbours = [
        Entry::Version("pins/selector.json.bak", "n1", true),
        Entry::Marker("pins/selector.json.bak", "n0", false),
        Entry::Version("pins/selector.json/child", "n2", true),
    ];
    let mut entries = vec![Entry::Version(KEY, "v1", true)];
    entries.extend(neighbours);
    let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &entries))).await;
    assert_eq!(run.outcome.as_ref().unwrap().version(), "v1");
    assert_read_only(&run);

    // Only a neighbour is listed: this is key-prefix presence, not evidence for the key.
    let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &neighbours))).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::NoVersions);

    // An empty listing is not evidence either.
    let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &[]))).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::NoVersions);
}

#[tokio::test]
async fn second_incarnation_is_refused_in_either_order() {
    for entries in [
        [
            Entry::Version(KEY, "v2", true),
            Entry::Version(KEY, "v1", false),
        ],
        [
            Entry::Version(KEY, "v1", true),
            Entry::Version(KEY, "v0", false),
        ],
    ] {
        let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &entries))).await;
        assert_eq!(refusal(&run), &S3VersionHistoryRefusal::ExtraIncarnation);
        assert_read_only(&run);
    }
}

#[tokio::test]
async fn delete_marker_null_and_missing_versions_are_refused() {
    for (entries, expected) in [
        (
            vec![
                Entry::Marker(KEY, "m1", true),
                Entry::Version(KEY, "v1", false),
            ],
            S3VersionHistoryRefusal::DeleteMarker,
        ),
        (
            vec![
                Entry::Version(KEY, "v1", true),
                Entry::Marker(KEY, "m0", false),
            ],
            S3VersionHistoryRefusal::DeleteMarker,
        ),
        (
            vec![Entry::Marker(KEY, "m1", true)],
            S3VersionHistoryRefusal::DeleteMarker,
        ),
        (
            vec![Entry::Version(KEY, "null", true)],
            S3VersionHistoryRefusal::NullVersion,
        ),
        (
            vec![
                Entry::Version(KEY, "v1", true),
                Entry::Version(KEY, "null", false),
            ],
            S3VersionHistoryRefusal::NullVersion,
        ),
        (vec![Entry::NoId(KEY)], S3VersionHistoryRefusal::NullVersion),
    ] {
        let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &entries))).await;
        assert_eq!(refusal(&run), &expected);
        assert_read_only(&run);
    }
}

#[tokio::test]
async fn mismatched_or_non_latest_sole_version_is_refused() {
    let run = observe(KEY, "v1", Reply::Body(valid(KEY, "v9"))).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::VersionMismatch);
    let run = observe(
        KEY,
        "v1",
        Reply::Body(listing(KEY, false, &[Entry::Version(KEY, "v1", false)])),
    )
    .await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::NotLatest);
}

#[tokio::test]
async fn truncation_is_refused_even_when_the_visible_page_looks_clean() {
    // A neighbour after the exact key does not excuse truncation: marker order is not trusted.
    let run = observe(
        KEY,
        "v1",
        Reply::Body(listing(
            KEY,
            true,
            &[
                Entry::Version(KEY, "v1", true),
                Entry::Version("pins/selector.json.bak", "n1", true),
            ],
        )),
    )
    .await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::Truncated);

    // No entry for the exact key on a truncated page cannot show absence.
    let run = observe(
        KEY,
        "v1",
        Reply::Body(listing(
            KEY,
            true,
            &[
                Entry::Version("pins/selector.json.a", "n1", true),
                Entry::Version("pins/selector.json.b", "n2", true),
            ],
        )),
    )
    .await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::Truncated);

    // A full truncated page of one key is a definite second incarnation.
    let versions = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let entries: Vec<Entry> = (0..MAX_KEYS)
        .map(|i| Entry::Version(KEY, versions[i % versions.len()], i == 0))
        .collect();
    let run = observe(KEY, "a", Reply::Body(listing(KEY, true, &entries))).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::ExtraIncarnation);
    // The adapter never follows a continuation.
    assert_eq!(list_requests(&run).len(), 1);
}

#[tokio::test]
async fn response_bounds_are_enforced_without_following_anything() {
    let run = observe(KEY, "v1", Reply::DeclaredOversize).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::ResponseTooLarge);
    let run = observe(KEY, "v1", Reply::StreamedOversize).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::ResponseTooLarge);

    // One entry more than max-keys is refused even though the body is small.
    let entries: Vec<Entry> = std::iter::once(Entry::Version(KEY, "v1", true))
        .chain(std::iter::repeat_n(
            Entry::Version("pins/selector.json.n", "n", true),
            MAX_KEYS,
        ))
        .collect();
    let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &entries))).await;
    assert!(matches!(
        refusal(&run),
        S3VersionHistoryRefusal::Malformed(_)
    ));

    // Exactly max-keys entries is within budget.
    let entries: Vec<Entry> = std::iter::once(Entry::Version(KEY, "v1", true))
        .chain(std::iter::repeat_n(
            Entry::Version("pins/selector.json.n", "n", true),
            MAX_KEYS - 1,
        ))
        .collect();
    let run = observe(KEY, "v1", Reply::Body(listing(KEY, false, &entries))).await;
    assert_eq!(run.outcome.unwrap().version(), "v1");
}

fn tampered_bodies() -> Vec<(&'static str, String)> {
    let good = valid(KEY, "v1");
    vec![
        (
            "other bucket",
            good.replace("<Name>proof</Name>", "<Name>other</Name>"),
        ),
        (
            "other prefix",
            good.replace(
                "<Prefix>pins/selector.json</Prefix>",
                "<Prefix>pins/x</Prefix>",
            ),
        ),
        (
            "no encoding",
            good.replace("<EncodingType>url</EncodingType>", ""),
        ),
        (
            "not url encoding",
            good.replace(
                "<EncodingType>url</EncodingType>",
                "<EncodingType>none</EncodingType>",
            ),
        ),
        (
            "other max-keys",
            good.replace("<MaxKeys>32</MaxKeys>", "<MaxKeys>1000</MaxKeys>"),
        ),
        (
            "no truncation flag",
            good.replace("<IsTruncated>false</IsTruncated>", ""),
        ),
        (
            "bad truncation flag",
            good.replace(
                "<IsTruncated>false</IsTruncated>",
                "<IsTruncated>no</IsTruncated>",
            ),
        ),
        (
            "echoed marker",
            good.replace("<KeyMarker></KeyMarker>", "<KeyMarker>a</KeyMarker>"),
        ),
        (
            "common prefixes",
            good.replace(
                "</ListVersionsResult>",
                "<CommonPrefixes><Prefix>p/</Prefix></CommonPrefixes></ListVersionsResult>",
            ),
        ),
        (
            "duplicate key",
            good.replace(
                "<Key>pins/selector.json</Key>",
                "<Key>pins/selector.json</Key><Key>pins/selector.json</Key>",
            ),
        ),
        (
            "bad percent",
            good.replace(
                "<Key>pins/selector.json</Key>",
                "<Key>pins/selector%zz.json</Key>",
            ),
        ),
        (
            "bad bool",
            good.replace("<IsLatest>true</IsLatest>", "<IsLatest>yes</IsLatest>"),
        ),
        (
            "entity",
            good.replace("<?xml", "<!DOCTYPE a [<!ENTITY e \"x\">]><?xml"),
        ),
        ("doctype", format!("<!DOCTYPE ListVersionsResult>{good}")),
        ("wrong root", good.replace("ListVersionsResult", "Other")),
        ("cut off", good[..good.len() - 30].to_owned()),
        (
            "trailing element",
            good.replace("</ListVersionsResult>", "</ListVersionsResult><Version/>"),
        ),
        ("empty", String::new()),
        (
            "error body",
            "<Error><Code>AccessDenied</Code></Error>".to_owned(),
        ),
        (
            "entry outside prefix",
            listing(KEY, false, &[Entry::Version("pins/other.json", "v1", true)]),
        ),
        (
            "keys out of order",
            listing(
                KEY,
                false,
                &[
                    Entry::Version("pins/selector.json.z", "n", true),
                    Entry::Version(KEY, "v1", true),
                ],
            ),
        ),
    ]
}

#[tokio::test]
async fn malformed_responses_are_refused() {
    let tampered = tampered_bodies();
    for (name, body) in tampered {
        let run = observe(KEY, "v1", Reply::Body(body)).await;
        assert!(
            matches!(refusal(&run), S3VersionHistoryRefusal::Malformed(_)),
            "{name}: {:?}",
            run.outcome
        );
        assert_read_only(&run);
    }
    let run = observe(KEY, "v1", Reply::Bytes(vec![0xff, 0xfe, b'<'])).await;
    assert!(matches!(
        refusal(&run),
        S3VersionHistoryRefusal::Malformed(_)
    ));
}

#[tokio::test]
async fn unusual_key_encoding_round_trips_exactly() {
    let neighbour = "pins/sp ace+plus&amp=$,;:@!'()x.json.é💾";
    let entries = [
        Entry::Version(UNUSUAL_KEY, "v+/=1", true),
        Entry::Version(neighbour, "n1", true),
    ];
    let run = observe(
        UNUSUAL_KEY,
        "v+/=1",
        Reply::Body(listing(UNUSUAL_KEY, false, &entries)),
    )
    .await;
    let evidence = run.outcome.as_ref().unwrap();
    assert_eq!((evidence.key(), evidence.version()), (UNUSUAL_KEY, "v+/=1"));
    let request = list_requests(&run)[0];
    let target = request
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    let url = Url::parse(&format!("http://loopback{target}")).unwrap();
    assert!(
        url.query_pairs()
            .any(|(name, value)| name == "prefix" && value == UNUSUAL_KEY)
    );

    // A response that spells the key differently is not the same key.
    let lookalike = listing(
        UNUSUAL_KEY,
        false,
        &[Entry::Version(
            "pins/sp ace+plus&amp=e 💾.json",
            "v+/=1",
            true,
        )],
    );
    let run = observe(UNUSUAL_KEY, "v+/=1", Reply::Body(lookalike)).await;
    assert!(matches!(
        refusal(&run),
        S3VersionHistoryRefusal::Malformed(_)
    ));
    // A literal plus in the key must not be read as a space.
    let plus_as_space = valid(UNUSUAL_KEY, "v+/=1").replace("ace%2Bplus", "ace+plus");
    let run = observe(UNUSUAL_KEY, "v+/=1", Reply::Body(plus_as_space)).await;
    assert!(matches!(
        refusal(&run),
        S3VersionHistoryRefusal::Malformed(_)
    ));
}

#[tokio::test]
async fn non_canonical_keys_are_refused_before_any_request() {
    let (backend, stop, server) = start_server("v1", Reply::Body(valid(KEY, "v1")));
    for key in [
        "pins/é💾.json",
        "pins/a%2Fb.json",
        "/pins/x.json",
        "pins/a?b.json",
    ] {
        assert!(
            backend
                .read_exact_incarnation(key, BODY.len())
                .await
                .is_err()
        );
    }
    stop.send(()).unwrap();
    assert!(server.await.unwrap().is_empty());
}

#[tokio::test]
async fn provider_failures_are_distinguished_and_never_followed() {
    for (reply, expected) in [
        (Reply::Status(403), S3VersionHistoryRefusal::Unauthorized),
        (Reply::Status(401), S3VersionHistoryRefusal::Unauthorized),
        (
            Reply::Status(404),
            S3VersionHistoryRefusal::UnexpectedStatus(404),
        ),
        (
            Reply::Status(503),
            S3VersionHistoryRefusal::UnexpectedStatus(503),
        ),
        (
            Reply::Redirect,
            S3VersionHistoryRefusal::UnexpectedStatus(307),
        ),
        (Reply::Withhold, S3VersionHistoryRefusal::Transport),
    ] {
        let run = observe(KEY, "v1", reply).await;
        assert_eq!(refusal(&run), &expected);
        // One object read and exactly one listing attempt: no retry, no redirect.
        assert_eq!(list_requests(&run).len(), 1);
        assert_read_only(&run);
    }
}

#[tokio::test]
async fn foreign_authority_and_unsupported_profiles_send_no_listing() {
    let (backend, stop, server) = start_server("v1", Reply::Body(valid(KEY, "v1")));
    let (_, target) = backend
        .read_exact_incarnation(KEY, BODY.len())
        .await
        .unwrap();
    let (other, other_stop, other_server) = start_server("v1", Reply::Body(valid(KEY, "v1")));
    assert_eq!(
        other
            .attest_sole_current_version(&target)
            .await
            .unwrap_err(),
        S3VersionHistoryRefusal::ForeignAuthority
    );
    let unsupported = S3StorageBackend::from_builder(
        BUCKET,
        AmazonS3Builder::new()
            .with_bucket_name(BUCKET)
            .with_region(REGION)
            .with_skip_signature(true),
    )
    .unwrap();
    assert_eq!(
        unsupported
            .attest_sole_current_version(&target)
            .await
            .unwrap_err(),
        S3VersionHistoryRefusal::Unsupported
    );
    stop.send(()).unwrap();
    other_stop.send(()).unwrap();
    for requests in [server.await.unwrap(), other_server.await.unwrap()] {
        assert!(
            requests
                .iter()
                .all(|request| !request.starts_with(&format!("GET /{BUCKET}?")))
        );
    }
}

#[tokio::test]
async fn key_only_reads_are_not_version_history_evidence() {
    // `head` and `list` answer for the key alone and are unchanged by this capability.
    let (backend, stop, server) = start_server("v1", Reply::Status(500));
    let _ = backend.head(KEY).await;
    stop.send(()).unwrap();
    let requests = server.await.unwrap();
    assert!(requests.iter().all(|request| !request.contains("versions")));
}

#[tokio::test]
async fn continuation_markers_contradict_a_complete_page() {
    let good = valid(KEY, "v1");
    let with = |markers: &str| good.replace("</IsTruncated>", &format!("</IsTruncated>{markers}"));
    for markers in [
        "<NextKeyMarker>x</NextKeyMarker>",
        "<NextVersionIdMarker>y</NextVersionIdMarker>",
        "<NextKeyMarker> </NextKeyMarker>",
        "<NextVersionIdMarker> </NextVersionIdMarker>",
        "<NextKeyMarker>x</NextKeyMarker><NextVersionIdMarker>y</NextVersionIdMarker>",
    ] {
        let run = observe(KEY, "v1", Reply::Body(with(markers))).await;
        assert!(
            matches!(refusal(&run), S3VersionHistoryRefusal::Malformed(_)),
            "{markers}: {:?}",
            run.outcome
        );
        assert_read_only(&run);
    }
    // Absent or empty markers on a complete page remain legitimate.
    for markers in [
        "",
        "<NextKeyMarker></NextKeyMarker>",
        "<NextVersionIdMarker/>",
        "<NextKeyMarker/><NextVersionIdMarker></NextVersionIdMarker>",
    ] {
        let run = observe(KEY, "v1", Reply::Body(with(markers))).await;
        assert_eq!(run.outcome.unwrap().version(), "v1", "{markers}");
    }
    // A truncated page with markers keeps its own verdict.
    let truncated = listing(
        KEY,
        true,
        &[
            Entry::Version(KEY, "v1", true),
            Entry::Version("pins/selector.json.bak", "n1", true),
        ],
    );
    assert!(truncated.contains("<NextKeyMarker>x</NextKeyMarker>"));
    let run = observe(KEY, "v1", Reply::Body(truncated)).await;
    assert_eq!(refusal(&run), &S3VersionHistoryRefusal::Truncated);
}
