//! Qualification gate for the simulated S3 conditional conflict: only an If-Match
//! update that gets a strict 409 `ConditionalRequestConflict` is a confirmed
//! conflict, a create's 409 is surfaced once as `AlreadyExists`, and anything
//! else (other code, undecodable body) fails closed as unconfirmed.
//!
//! Numeric loopback only. The switch is process-wide, so this file is separate
//! from the ordinary transport contract.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/loopback.rs"]
mod loopback;

use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{
    ClientOptions, Error, ObjectStore, PutMode, PutOptions, PutPayload,
    QUALIFICATION_SIMULATED_CONDITIONAL_CONFLICT, RetryConfig, UpdateVersion,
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

fn conflict_body(code: &str) -> Vec<u8> {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>m</Message></Error>"
    )
    .into_bytes()
}

async fn put(server: &loopback::Server, retries: usize, mode: PutMode) -> Error {
    store(&server.endpoint, retries)
        .put_opts(
            &Path::from("k"),
            PutPayload::from_static(b"x"),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
}

fn if_match() -> PutMode {
    PutMode::Update(UpdateVersion {
        e_tag: Some("\"etag\"".to_owned()),
        version: None,
    })
}

#[tokio::test]
async fn simulated_conflict_applies_only_to_a_strict_if_match_update() {
    QUALIFICATION_SIMULATED_CONDITIONAL_CONFLICT
        .set(())
        .unwrap();

    let strict = loopback::reply(
        "409 Conflict",
        "",
        &conflict_body("ConditionalRequestConflict"),
    );

    // A duplicate create stays AlreadyExists and is not retried.
    let server = loopback::start(vec![strict.clone()]).await;
    let error = put(&server, 2, PutMode::Create).await;
    assert!(matches!(error, Error::AlreadyExists { .. }), "{error:?}");
    assert_eq!(server.requests().len(), 1);

    // A 412 on a create is the existing-object answer: AlreadyExists after one request,
    // sent with If-None-Match: * and without If-Match.
    let server = loopback::start(vec![loopback::reply("412 Precondition Failed", "", b"")]).await;
    let error = put(&server, 2, PutMode::Create).await;
    assert!(matches!(error, Error::AlreadyExists { .. }), "{error:?}");
    assert_eq!(server.requests().len(), 1);
    let wire = server.raw_requests()[0].to_ascii_lowercase();
    assert!(wire.contains("if-none-match: *"), "{wire}");
    assert!(!wire.contains("if-match:"), "{wire}");

    // A strict conflict on an If-Match update is confirmed (typed, after the retry).
    let server = loopback::start(vec![strict]).await;
    let error = put(&server, 1, if_match()).await;
    assert!(matches!(error, Error::AlreadyExists { .. }), "{error:?}");
    assert_eq!(server.requests().len(), 2);
    let wire = server.raw_requests()[0].to_ascii_lowercase();
    assert!(wire.contains("if-match: \"etag\""), "{wire}");
    assert!(!wire.contains("if-none-match:"), "{wire}");

    // Another code, or a body that is not UTF-8, is unconfirmed.
    for body in [conflict_body("OperationAborted"), vec![0xff, 0xfe, 0xfd]] {
        let server = loopback::start(vec![loopback::reply("409 Conflict", "", &body)]).await;
        let error = put(&server, 0, if_match()).await;
        assert!(matches!(error, Error::Generic { .. }), "{error:?}");
        assert_eq!(server.requests().len(), 1);
    }
}
