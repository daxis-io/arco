//! Endpoint checks follow the endpoint that the S3 client itself uses.

use std::time::Duration;

use arco_core::storage::StorageBackend;
use object_store::ClientConfigKey;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};

use crate::{S3StorageBackend, effective_endpoint, r2_origin, reaches_regional_s3, signs_put_body};

const BUCKET: &str = "proof";
const AWS: &str = "https://s3.us-east-1.amazonaws.com";
const CUSTOM: &str = "https://storage.example";
const OTHER: &str = "https://other.example";
const MINIO: &str = "http://127.0.0.1:9000";
const R2: &str = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";

const AUTO: (&str, &str) = ("AWS_REGION", "auto");

type Settings = &'static [(&'static str, &'static str)];

/// Applies named settings as `AmazonS3Builder::from_env` does, but without
/// the process environment, which other tests share.
fn configured(settings: Settings) -> AmazonS3Builder {
    let builder = AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region("us-east-1")
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key");
    settings.iter().fold(builder, |builder, (name, value)| {
        let Ok(key) = name.to_ascii_lowercase().parse::<AmazonS3ConfigKey>() else {
            return builder;
        };
        builder.with_config(key, *value)
    })
}

/// Checks the endpoint against a URL signed by the real client, then returns
/// whether exact deletes and R2 handling are on. Signing sends no request.
async fn profile(settings: Settings, endpoint: Option<&str>) -> (bool, bool) {
    let builder = configured(settings);
    assert_eq!(
        effective_endpoint(&builder).as_deref(),
        endpoint,
        "{settings:?}"
    );
    let r2_tokens = r2_origin(&builder).is_some();
    let backend = S3StorageBackend::from_builder(BUCKET, builder).unwrap();
    let signed = backend.signed_url("key", Duration::from_mins(1)).await;
    if endpoint == Some("") {
        assert!(signed.is_err(), "{settings:?}");
    } else {
        let expected = format!("{}/{BUCKET}/key?", endpoint.unwrap_or(AWS));
        assert!(signed.unwrap().starts_with(&expected), "{settings:?}");
    }
    let exact_delete = backend.exact_delete_client.is_some();
    assert_eq!(backend.verifies_put_body, exact_delete, "{settings:?}");
    assert_eq!(
        backend.matches_r2_authority(R2, BUCKET),
        r2_tokens,
        "{settings:?}"
    );
    (exact_delete, r2_tokens)
}

#[tokio::test]
async fn only_the_default_aws_endpoint_allows_exact_delete() {
    // The client reads no profile file and does not know the setting that
    // ignores configured endpoints.
    let cases: [Settings; 3] = [
        &[],
        &[("AWS_PROFILE", "custom-endpoint")],
        &[("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true")],
    ];
    for settings in cases {
        assert_eq!(profile(settings, None).await, (true, false));
    }
}

#[tokio::test]
async fn a_configured_endpoint_refuses_exact_delete() {
    let cases: [(Settings, &str); 11] = [
        (&[("AWS_ENDPOINT", MINIO)], MINIO),
        (&[("AWS_ENDPOINT", AWS)], AWS),
        (&[("AWS_ENDPOINT_URL", CUSTOM)], CUSTOM),
        (&[("AWS_ENDPOINT_URL_S3", CUSTOM)], CUSTOM),
        // The S3-specific setting wins in either order.
        (
            &[("AWS_ENDPOINT_URL", OTHER), ("AWS_ENDPOINT_URL_S3", CUSTOM)],
            CUSTOM,
        ),
        (
            &[("AWS_ENDPOINT_URL_S3", CUSTOM), ("AWS_ENDPOINT_URL", AWS)],
            CUSTOM,
        ),
        (
            &[
                ("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true"),
                ("AWS_ENDPOINT_URL_S3", CUSTOM),
            ],
            CUSTOM,
        ),
        // A blank value counts as set, so the client has no usable endpoint.
        (&[("AWS_ENDPOINT_URL", "")], ""),
        (&[("AWS_ENDPOINT_URL_S3", "")], ""),
        (
            &[("AWS_ENDPOINT_URL", CUSTOM), ("AWS_ENDPOINT_URL_S3", "")],
            "",
        ),
        (
            &[("AWS_ENDPOINT_URL", ""), ("AWS_ENDPOINT_URL_S3", CUSTOM)],
            CUSTOM,
        ),
    ];
    for (settings, endpoint) in cases {
        assert_eq!(profile(settings, Some(endpoint)).await, (false, false));
    }
}

#[tokio::test]
async fn r2_is_recognized_by_the_endpoint_in_use() {
    let cases: [(Settings, &str, bool); 4] = [
        (&[AUTO, ("AWS_ENDPOINT", R2)], R2, true),
        (&[AUTO, ("AWS_ENDPOINT_URL_S3", R2)], R2, true),
        (
            &[AUTO, ("AWS_ENDPOINT", CUSTOM), ("AWS_ENDPOINT_URL_S3", R2)],
            R2,
            true,
        ),
        (
            &[AUTO, ("AWS_ENDPOINT", R2), ("AWS_ENDPOINT_URL_S3", CUSTOM)],
            CUSTOM,
            false,
        ),
    ];
    for (settings, endpoint, r2) in cases {
        assert_eq!(profile(settings, Some(endpoint)).await, (false, r2));
    }
}

#[tokio::test]
async fn r2_spelling_does_not_change_either_r2_decision() {
    let upper = R2.to_ascii_uppercase();
    for endpoint in [
        format!("{R2}/"),
        format!("{R2}//"),
        format!("{R2}:443"),
        upper.clone(),
        format!("{upper}/"),
    ] {
        for key in [AmazonS3ConfigKey::Endpoint, AmazonS3ConfigKey::S3Endpoint] {
            let builder = configured(&[AUTO]).with_config(key, &endpoint);
            assert_eq!(r2_origin(&builder).as_deref(), Some(R2), "{endpoint}");
            let backend = S3StorageBackend::from_builder(BUCKET, builder.clone()).unwrap();
            let signed = backend.signed_url("key", Duration::from_mins(1)).await;
            assert!(
                signed.unwrap().starts_with(&format!("{R2}/{BUCKET}/key?")),
                "{endpoint}"
            );
            assert!(backend.matches_r2_authority(R2, BUCKET), "{endpoint}");

            // Reader authority still needs signed path-style requests to `auto`
            // and a validated certificate.
            for builder in [
                builder.clone().with_region("us-east-1"),
                builder.clone().with_virtual_hosted_style_request(true),
                builder.clone().with_skip_signature(true),
                builder.with_config(
                    AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
                    "true",
                ),
            ] {
                let backend = S3StorageBackend::from_builder(BUCKET, builder).unwrap();
                assert!(!backend.matches_r2_authority(R2, BUCKET), "{endpoint}");
            }
        }
    }
}

#[tokio::test]
async fn a_region_or_bucket_that_changes_the_host_is_not_trusted() {
    let bucket = "storage.example#";
    for (bucket, builder, host) in [
        (
            BUCKET,
            configured(&[("AWS_REGION", "storage.example/")]),
            "https://s3.storage.example/",
        ),
        (
            bucket,
            configured(&[])
                .with_bucket_name(bucket)
                .with_virtual_hosted_style_request(true),
            "https://storage.example/",
        ),
    ] {
        let backend = S3StorageBackend::from_builder(bucket, builder).unwrap();
        let signed = backend.signed_url("key", Duration::from_mins(1)).await;
        assert!(signed.unwrap().starts_with(host));
        assert!(backend.exact_delete_client.is_none());
        assert!(!backend.verifies_put_body);
    }
}

#[test]
fn a_proxy_that_can_answer_for_s3_is_not_trusted() {
    let proxied = configured(&[("AWS_PROXY_URL", "http://127.0.0.1:1")]);
    assert!(reaches_regional_s3(BUCKET, &proxied));
    assert!(signs_put_body(BUCKET, &proxied));

    let intercepted = proxied.with_config(
        AmazonS3ConfigKey::Client(ClientConfigKey::ProxyCaCertificate),
        "test-ca",
    );
    assert!(!reaches_regional_s3(BUCKET, &intercepted));
    assert!(!signs_put_body(BUCKET, &intercepted));
}
