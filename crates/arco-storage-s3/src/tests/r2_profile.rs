use std::sync::Arc;

use arco_core::{MemoryBackend, RootStorage, ScopedStorage, StorageBackend};
use object_store::aws::AmazonS3Builder;

use crate::S3StorageBackend;

#[test]
fn r2_profile_follows_the_read_adapter_through_scoped_and_root_storage() -> arco_core::Result<()> {
    let endpoint = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";
    assert!(!MemoryBackend::new().is_r2());
    for (url, region, expected) in [
        (endpoint, "auto", true),
        (endpoint, "us-east-1", false),
        ("https://s3.us-east-1.amazonaws.com", "us-east-1", false),
        ("http://127.0.0.1:9000", "auto", false),
    ] {
        let builder = AmazonS3Builder::new()
            .with_bucket_name("probe")
            .with_region(region)
            .with_endpoint(url)
            .with_access_key_id("test-access-key")
            .with_secret_access_key("test-secret-key");
        let adapter = S3StorageBackend::from_builder("probe", builder)?;
        assert_eq!(adapter.is_r2(), expected);
        let scoped = ScopedStorage::new(Arc::new(adapter), "tenant", "workspace")?;
        assert_eq!(RootStorage::from(scoped).is_r2(), expected);
    }
    Ok(())
}
