//! Offline loopback contracts for the vendored `object_store` 0.14.3 S3 client.
//!
//! These pin what Arco relied on in 0.11: a single-key delete is a plain
//! `DELETE`, a larger batch is one `DeleteObjects` POST, a create's 409 is not
//! retried, and a terminal 404/409/412 keeps its typed error when the provider
//! body is not UTF-8. They use a numeric loopback fixture and no provider.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/loopback.rs"]
mod loopback;

use futures::StreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{
    ClientOptions, Error, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    RetryConfig, UpdateVersion,
};

fn store(endpoint: &str, max_retries: usize) -> AmazonS3 {
    AmazonS3Builder::new()
        .with_bucket_name("bucket")
        .with_region("us-east-1")
        .with_endpoint(endpoint)
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key")
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_retry(RetryConfig {
            max_retries,
            ..Default::default()
        })
        .with_client_options(ClientOptions::new().with_allow_http(true))
        .build()
        .unwrap()
}

fn create() -> PutOptions {
    PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    }
}

fn update() -> PutOptions {
    PutOptions {
        mode: PutMode::Update(UpdateVersion {
            e_tag: Some("\"etag\"".to_owned()),
            version: None,
        }),
        ..Default::default()
    }
}

const NOT_UTF8: &[u8] = &[0xff, 0xfe, 0xfd];

#[tokio::test]
async fn single_key_delete_is_a_plain_delete() {
    let server = loopback::start(vec![loopback::reply("204 No Content", "", b"")]).await;
    store(&server.endpoint, 0)
        .delete(&Path::from("k/a"))
        .await
        .unwrap();
    assert_eq!(server.requests(), ["DELETE /bucket/k/a HTTP/1.1"]);
}

#[tokio::test]
async fn single_key_delete_of_a_missing_key_is_not_found() {
    let server = loopback::start(vec![loopback::reply("404 Not Found", "", b"")]).await;
    let error = store(&server.endpoint, 0)
        .delete(&Path::from("k/a"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::NotFound { .. }), "{error:?}");
    assert_eq!(server.requests(), ["DELETE /bucket/k/a HTTP/1.1"]);
}

#[tokio::test]
async fn a_two_key_batch_is_one_delete_objects_request() {
    let body = br#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Deleted><Key>b</Key></Deleted></DeleteResult>"#;
    let server = loopback::start(vec![loopback::reply(
        "200 OK",
        "Content-Type: application/xml\r\n",
        body,
    )])
    .await;
    let paths = vec![Ok(Path::from("a")), Ok(Path::from("b"))];
    let results = store(&server.endpoint, 0)
        .delete_stream(futures::stream::iter(paths).boxed())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0].starts_with("POST /bucket?delete"),
        "{requests:?}"
    );
}

#[tokio::test]
async fn a_one_key_delete_stream_stays_a_delete_objects_request() {
    let body = br#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted></DeleteResult>"#;
    let server = loopback::start(vec![loopback::reply(
        "200 OK",
        "Content-Type: application/xml\r\n",
        body,
    )])
    .await;
    let results = store(&server.endpoint, 0)
        .delete_stream(futures::stream::iter(vec![Ok(Path::from("a"))]).boxed())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(results.len(), 1);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(
        requests[0].starts_with("POST /bucket?delete"),
        "{requests:?}"
    );
}

#[tokio::test]
async fn create_conflict_is_not_retried_and_is_already_exists() {
    let server = loopback::start(vec![loopback::reply("409 Conflict", "", b"")]).await;
    let error = store(&server.endpoint, 2)
        .put_opts(&Path::from("k"), PutPayload::from_static(b"x"), create())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AlreadyExists { .. }), "{error:?}");
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn update_conflict_is_retried_then_already_exists() {
    let server = loopback::start(vec![loopback::reply("409 Conflict", "", b"")]).await;
    let error = store(&server.endpoint, 1)
        .put_opts(&Path::from("k"), PutPayload::from_static(b"x"), update())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AlreadyExists { .. }), "{error:?}");
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn undecodable_terminal_bodies_keep_their_typed_status() {
    let server = loopback::start(vec![loopback::reply("404 Not Found", "", NOT_UTF8)]).await;
    let error = store(&server.endpoint, 0)
        .get(&Path::from("k"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::NotFound { .. }), "{error:?}");

    let server = loopback::start(vec![loopback::reply(
        "412 Precondition Failed",
        "",
        NOT_UTF8,
    )])
    .await;
    let error = store(&server.endpoint, 0)
        .put_opts(&Path::from("k"), PutPayload::from_static(b"x"), update())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Precondition { .. }), "{error:?}");

    let server = loopback::start(vec![loopback::reply("409 Conflict", "", NOT_UTF8)]).await;
    let error = store(&server.endpoint, 0)
        .put_opts(&Path::from("k"), PutPayload::from_static(b"x"), create())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AlreadyExists { .. }), "{error:?}");
}
