//! Google Cloud Storage adapter for Arco storage contracts.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::ffi::OsString;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, Result};
use arco_storage_object_store::{ObjectStoreBackend, no_automatic_request_retries};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::DynObjectStore;
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::signer::Signer as ObjectStoreSigner;

/// Google Cloud Storage implementation of the Arco storage contract.
#[derive(Debug, Clone)]
pub struct GcsStorageBackend {
    inner: ObjectStoreBackend,
}

impl GcsStorageBackend {
    /// Creates a Google Cloud Storage adapter from a bucket name or
    /// `gs://`/`gcs://` bucket reference.
    ///
    /// Credentials, endpoint, and client settings are read from the
    /// `GOOGLE_*` environment variables understood by the upstream builder,
    /// for example `GOOGLE_APPLICATION_CREDENTIALS`,
    /// `GOOGLE_SERVICE_ACCOUNT`, `GOOGLE_SERVICE_ACCOUNT_KEY`, and
    /// `GOOGLE_PROXY_URL`. A service-account key whose JSON sets
    /// `gcs_base_url` and `disable_oauth` points the adapter at a storage
    /// emulator. The unprefixed `SERVICE_ACCOUNT` alias is ignored, and the
    /// bucket argument always takes precedence over `GOOGLE_BUCKET`. With no
    /// `GOOGLE_*` variables set, the adapter uses the upstream defaults.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty bucket or invalid GCS configuration.
    pub fn new(bucket: &str) -> Result<Self> {
        Self::from_env_vars(bucket, std::env::vars_os())
    }

    fn from_env_vars<I>(bucket: &str, vars: I) -> Result<Self>
    where
        I: IntoIterator<Item = (OsString, OsString)>,
    {
        let bucket = normalize_bucket(bucket)?;
        let builder = configured_gcs_builder(&bucket, vars);
        let gcs = Arc::new(builder.clone().build().map_err(|error| {
            Error::storage_with_source(format!("failed to configure GCS bucket '{bucket}'"), error)
        })?);
        let conditional_gcs = Arc::new(
            builder
                .with_retry(no_automatic_request_retries())
                .build()
                .map_err(|error| {
                    Error::storage_with_source(
                        format!("failed to configure conditional GCS bucket '{bucket}'"),
                        error,
                    )
                })?,
        );
        let store: Arc<DynObjectStore> = gcs.clone();
        let conditional_write_store: Arc<DynObjectStore> = conditional_gcs;
        let signer: Arc<dyn ObjectStoreSigner> = gcs;
        Ok(Self {
            inner: ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
                store,
                conditional_write_store,
                Some(signer),
            ),
        })
    }
}

/// Builds the GCS client configuration from `GOOGLE_*` variables.
///
/// This mirrors `GoogleCloudStorageBuilder::from_env` but reads from the
/// supplied variables, so tests never mutate the process environment, and it
/// skips the unprefixed `SERVICE_ACCOUNT` alias, which is too generic a name
/// to treat as a credential path. Unknown `GOOGLE_*` names, such as
/// `GOOGLE_CLOUD_PROJECT`, are ignored as they are upstream.
fn configured_gcs_builder<I>(bucket: &str, vars: I) -> GoogleCloudStorageBuilder
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    vars.into_iter()
        .filter_map(|(key, value)| {
            let key = key.into_string().ok()?;
            let value = value.into_string().ok()?;
            if !key.starts_with("GOOGLE_") {
                return None;
            }
            let config_key = key.to_ascii_lowercase().parse::<GoogleConfigKey>().ok()?;
            Some((config_key, value))
        })
        .fold(GoogleCloudStorageBuilder::new(), |builder, (key, value)| {
            builder.with_config(key, value)
        })
        .with_bucket_name(bucket)
}

fn normalize_bucket(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("gs://")
        .or_else(|| trimmed.strip_prefix("gcs://"))
        .unwrap_or(trimmed);
    let bucket = without_scheme
        .split_once('/')
        .map_or(without_scheme, |(bucket, _)| bucket)
        .trim();
    if bucket.is_empty() {
        return Err(Error::InvalidInput(
            "GCS bucket name cannot be empty".to_string(),
        ));
    }
    Ok(bucket.to_string())
}

#[async_trait]
impl StorageBackend for GcsStorageBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::time::Duration;

    use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
    use bytes::Bytes;
    use object_store::ClientConfigKey;
    use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::{GcsStorageBackend, configured_gcs_builder, normalize_bucket};

    fn assert_storage_backend<T: StorageBackend>() {}

    fn env(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
        pairs
            .iter()
            .map(|(key, value)| (OsString::from(key), OsString::from(value)))
            .collect()
    }

    fn emulator_service_account_key(base_url: &str) -> String {
        format!(
            r#"{{"gcs_base_url":"{base_url}","disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}}"#
        )
    }

    const CONFIG_KEYS: [GoogleConfigKey; 7] = [
        GoogleConfigKey::ServiceAccount,
        GoogleConfigKey::ServiceAccountKey,
        GoogleConfigKey::ApplicationCredentials,
        GoogleConfigKey::Bucket,
        GoogleConfigKey::Client(ClientConfigKey::AllowHttp),
        GoogleConfigKey::Client(ClientConfigKey::ProxyUrl),
        GoogleConfigKey::Client(ClientConfigKey::Timeout),
    ];

    async fn read_request(socket: &mut TcpStream) -> String {
        let mut buffer = Vec::new();
        loop {
            let read = socket.read_buf(&mut buffer).await.unwrap();
            let Some(header_end) = buffer.windows(4).position(|window| window == b"\r\n\r\n")
            else {
                assert_ne!(read, 0, "connection closed before request headers");
                continue;
            };
            let headers = String::from_utf8_lossy(&buffer[..header_end]).to_ascii_lowercase();
            let content_length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| *name == "content-length")
                .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
            if buffer.len() >= header_end + 4 + content_length || read == 0 {
                return String::from_utf8_lossy(&buffer).into_owned();
            }
        }
    }

    #[test]
    fn gcs_backend_implements_storage_contract() {
        assert_storage_backend::<GcsStorageBackend>();
    }

    #[test]
    fn normalizes_gcs_bucket_references() {
        assert_eq!(
            normalize_bucket("gs://authority/path").unwrap(),
            "authority"
        );
        assert_eq!(normalize_bucket("gcs://authority").unwrap(), "authority");
        assert_eq!(normalize_bucket("authority").unwrap(), "authority");
        assert!(normalize_bucket("  ").is_err());
    }

    #[test]
    fn empty_environment_keeps_upstream_defaults() {
        let configured = configured_gcs_builder("authority", Vec::new());
        let upstream = GoogleCloudStorageBuilder::new().with_bucket_name("authority");
        for key in CONFIG_KEYS {
            assert_eq!(
                configured.get_config_value(&key),
                upstream.get_config_value(&key),
                "{key:?}"
            );
        }
    }

    #[test]
    fn maps_google_variables_and_ignores_unrelated_names() {
        let key = emulator_service_account_key("http://localhost:4443");
        let configured = configured_gcs_builder(
            "authority",
            env(&[
                ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
                ("GOOGLE_APPLICATION_CREDENTIALS", "/etc/arco/adc.json"),
                ("GOOGLE_PROXY_URL", "http://proxy.internal:3128"),
                ("GOOGLE_TIMEOUT", "45s"),
                ("GOOGLE_BUCKET", "environment-bucket"),
                ("GOOGLE_CLOUD_PROJECT", "unrelated-project"),
                ("SERVICE_ACCOUNT", "/unprefixed/alias.json"),
                ("AWS_ENDPOINT", "http://127.0.0.1:9000"),
            ]),
        );
        let value = |key: GoogleConfigKey| configured.get_config_value(&key);
        assert_eq!(value(GoogleConfigKey::ServiceAccountKey), Some(key));
        assert_eq!(
            value(GoogleConfigKey::ApplicationCredentials).as_deref(),
            Some("/etc/arco/adc.json")
        );
        assert_eq!(
            value(GoogleConfigKey::Client(ClientConfigKey::ProxyUrl)).as_deref(),
            Some("http://proxy.internal:3128")
        );
        assert_eq!(
            value(GoogleConfigKey::Client(ClientConfigKey::Timeout)).as_deref(),
            Some("45s")
        );
        assert_eq!(
            value(GoogleConfigKey::Bucket).as_deref(),
            Some("authority"),
            "the Arco bucket argument must win over GOOGLE_BUCKET"
        );
        assert_eq!(
            value(GoogleConfigKey::ServiceAccount),
            None,
            "the unprefixed SERVICE_ACCOUNT alias must be ignored"
        );
    }

    #[test]
    fn rejects_conflicting_service_account_sources() {
        let key = emulator_service_account_key("http://localhost:4443");
        let error = GcsStorageBackend::from_env_vars(
            "authority",
            env(&[
                ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
                ("GOOGLE_SERVICE_ACCOUNT", "/etc/arco/service-account.json"),
            ]),
        )
        .expect_err("a key and a key path must not both be accepted");
        assert!(error.to_string().contains("failed to configure GCS bucket"));
    }

    #[tokio::test]
    async fn emulator_key_redirects_requests_without_oauth() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for response in [
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"emulated\"\r\nx-goog-generation: 7\r\nConnection: close\r\n\r\n",
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                requests.push(read_request(&mut socket).await);
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
            requests
        });

        let backend = GcsStorageBackend::from_env_vars(
            "gs://emulated/prefix",
            env(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(&base_url),
            )]),
        )
        .unwrap();
        let write = timeout(
            Duration::from_secs(5),
            backend.put(
                "authority/head.json",
                Bytes::from_static(b"v1"),
                WritePrecondition::DoesNotExist,
            ),
        )
        .await
        .expect("conditional PUT reached the emulator endpoint")
        .unwrap();
        let WriteResult::Success { version } = &write else {
            panic!("emulated create-if-absent must succeed: {write:?}");
        };
        assert!(version.contains("\"7\""), "generation token: {version}");
        let head = timeout(
            Duration::from_secs(5),
            backend.head("authority/missing.json"),
        )
        .await
        .expect("HEAD reached the emulator endpoint")
        .unwrap();
        assert!(head.is_none());

        let requests = server.await.unwrap();
        let put = requests[0].to_ascii_lowercase();
        assert!(
            put.starts_with("put /emulated/authority%2fhead%2ejson "),
            "{put}"
        );
        assert!(put.contains("x-goog-if-generation-match: 0"), "{put}");
        assert!(
            put.lines()
                .filter(|line| line.starts_with("authorization:"))
                .all(|line| line.trim_end() == "authorization: bearer"),
            "disable_oauth must not attach a real token: {put}"
        );
        let head = requests[1].to_ascii_lowercase();
        assert!(
            head.starts_with("head /emulated/authority%2fmissing%2ejson "),
            "{head}"
        );
        assert!(!head.contains("authorization:"), "{head}");
    }
}
