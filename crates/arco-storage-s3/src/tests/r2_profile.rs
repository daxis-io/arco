use std::sync::Arc;

use arco_core::{MemoryBackend, RootStorage, ScopedStorage, StorageBackend};
use object_store::ClientConfigKey;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};

use crate::S3StorageBackend;

#[test]
fn r2_profile_follows_the_read_adapter_through_scoped_and_root_storage() -> arco_core::Result<()> {
    let endpoint = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";
    assert!(!MemoryBackend::new().is_r2());
    let base = AmazonS3Builder::new()
        .with_bucket_name("probe")
        .with_region("auto")
        .with_access_key_id("test-access-key")
        .with_secret_access_key("test-secret-key");
    let r2 = base.clone().with_endpoint(endpoint);
    let aws = "https://s3.us-east-1.amazonaws.com";
    // S3Endpoint is AWS_ENDPOINT_URL_S3 and takes precedence over AWS_ENDPOINT.
    for (builder, expected) in [
        (r2.clone(), true),
        (r2.clone().with_region("us-east-1"), false),
        (
            base.clone().with_endpoint(aws).with_region("us-east-1"),
            false,
        ),
        (base.clone().with_endpoint("http://127.0.0.1:9000"), false),
        (
            r2.clone().with_config(AmazonS3ConfigKey::S3Endpoint, aws),
            false,
        ),
        (
            base.with_config(AmazonS3ConfigKey::S3Endpoint, endpoint),
            true,
        ),
        (
            r2.with_config(
                AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
                "true",
            ),
            false,
        ),
    ] {
        let adapter = S3StorageBackend::from_builder("probe", builder)?;
        assert_eq!(adapter.is_r2(), expected);
        let scoped = ScopedStorage::new(Arc::new(adapter), "tenant", "workspace")?;
        assert_eq!(RootStorage::from(scoped).is_r2(), expected);
    }
    Ok(())
}
