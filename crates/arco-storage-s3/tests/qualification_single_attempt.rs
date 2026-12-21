//! Qualification gate: with the HTTP observer installed before construction, the
//! built-in client is single attempt (no proxy, no redirect, no reqwest retry), so
//! the origin's own request count equals the observer's callback counts, and the
//! callbacks carry the documented fields.
//!
//! Numeric loopback only; the proxy and redirect targets exist to prove they stay
//! unused. The observer is process-wide, so this file holds a single test.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/loopback.rs"]
mod loopback;

use std::sync::Mutex;

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{
    ClientOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
    QUALIFICATION_HTTP_OBSERVER, QualificationHttpObserver, RetryConfig,
};

static BEFORE: Mutex<Vec<String>> = Mutex::new(Vec::new());
static AFTER: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn before(
    method: &str,
    host: &str,
    path: &str,
    prefix: Option<&str>,
    if_match: bool,
    if_none_match_star: bool,
) {
    BEFORE.lock().unwrap().push(format!(
        "{method} {host} {path} {prefix:?} {if_match} {if_none_match_star}"
    ));
}

fn after(method: &str, retry: usize, status: Option<u16>, delete_marker: bool) {
    AFTER
        .lock()
        .unwrap()
        .push(format!("{method} {retry} {status:?} {delete_marker}"));
}

#[tokio::test]
async fn installed_hooks_make_the_built_in_client_single_attempt() {
    QUALIFICATION_HTTP_OBSERVER
        .set(QualificationHttpObserver { before, after })
        .unwrap();
    let proxy = loopback::start(vec![loopback::reply("200 OK", "", b"")]).await;
    let target = loopback::start(vec![loopback::reply("200 OK", "", b"")]).await;
    let location = format!("Location: {}/redirected\r\n", target.endpoint);
    let origin = loopback::start(vec![
        loopback::reply("307 Temporary Redirect", &location, b""),
        loopback::reply("307 Temporary Redirect", &location, b""),
        loopback::reply("204 No Content", "x-amz-delete-marker: true\r\n", b""),
    ])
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
    store.delete(&Path::from("k")).await.unwrap();

    let served = origin.requests();
    assert_eq!(
        served,
        [
            "PUT /bucket/k HTTP/1.1",
            "GET /bucket/k HTTP/1.1",
            "DELETE /bucket/k HTTP/1.1"
        ]
    );
    let host = origin.endpoint.trim_start_matches("http://");
    let host = host.split(':').next().unwrap();
    assert_eq!(
        *BEFORE.lock().unwrap(),
        [
            format!("PUT {host} /bucket/k None false true"),
            format!("GET {host} /bucket/k None false false"),
            format!("DELETE {host} /bucket/k None false false"),
        ]
    );
    assert_eq!(
        *AFTER.lock().unwrap(),
        [
            "PUT 0 Some(307) false",
            "GET 0 Some(307) false",
            "DELETE 0 Some(204) true",
        ]
    );
    // The request goes to the origin once per operation: nothing via the proxy and
    // no redirect followed.
    assert!(proxy.requests().is_empty(), "{:?}", proxy.requests());
    assert!(target.requests().is_empty(), "{:?}", target.requests());
}
