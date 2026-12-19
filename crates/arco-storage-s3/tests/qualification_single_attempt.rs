//! Qualification gate: with the HTTP observer installed before construction, the
//! built-in client is single attempt (no proxy, no redirect, no reqwest retry), so
//! the origin's own request count equals the observer's callback counts.
//!
//! Numeric loopback only; the proxy and redirect targets exist to prove they stay
//! unused. The observer is process-wide, so this file holds a single test.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/loopback.rs"]
mod loopback;

use std::sync::atomic::{AtomicUsize, Ordering};

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{
    ClientOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    QUALIFICATION_HTTP_OBSERVER, QualificationHttpObserver, RetryConfig,
};

static BEFORE: AtomicUsize = AtomicUsize::new(0);
static AFTER: AtomicUsize = AtomicUsize::new(0);

fn before(_: &str, _: &str, _: &str, _: Option<&str>, _: bool, _: bool) {
    BEFORE.fetch_add(1, Ordering::SeqCst);
}

fn after(_: &str, _: usize, _: Option<u16>, _: bool) {
    AFTER.fetch_add(1, Ordering::SeqCst);
}

#[tokio::test]
async fn installed_hooks_make_the_built_in_client_single_attempt() {
    QUALIFICATION_HTTP_OBSERVER
        .set(QualificationHttpObserver { before, after })
        .unwrap();
    let proxy = loopback::start(vec![loopback::reply("200 OK", "", b"")]).await;
    let target = loopback::start(vec![loopback::reply("200 OK", "", b"")]).await;
    let location = format!("Location: {}/redirected\r\n", target.endpoint);
    let origin = loopback::start(vec![loopback::reply(
        "307 Temporary Redirect",
        &location,
        b"",
    )])
    .await;
    let store = AmazonS3Builder::new()
        .with_bucket_name("bucket")
        .with_region("us-east-1")
        .with_endpoint(&origin.endpoint)
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key")
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                // An explicit proxy must not be used by a qualification client.
                .with_proxy_url(&proxy.endpoint),
        )
        .build()
        .unwrap();

    let create = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    store
        .put_opts(&Path::from("k"), PutPayload::from_static(b"x"), create)
        .await
        .unwrap_err();
    store.get(&Path::from("k")).await.unwrap_err();

    let served = origin.requests().len();
    assert_eq!(served, 2, "{:?}", origin.requests());
    assert_eq!(BEFORE.load(Ordering::SeqCst), served);
    assert_eq!(AFTER.load(Ordering::SeqCst), served);
    assert!(proxy.requests().is_empty(), "{:?}", proxy.requests());
    assert!(target.requests().is_empty(), "{:?}", target.requests());
}
