//! Google Cloud Storage adapter for Arco storage contracts.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, Result};
use arco_storage_object_store::{ObjectStoreBackend, no_automatic_request_retries};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::signer::Signer as ObjectStoreSigner;
use object_store::{ClientConfigKey, DynObjectStore};

/// Google Cloud Storage implementation of the Arco storage contract.
#[derive(Debug, Clone)]
pub struct GcsStorageBackend {
    inner: ObjectStoreBackend,
}

impl GcsStorageBackend {
    /// Creates a Google Cloud Storage adapter from a bucket name or
    /// `gs://`/`gcs://` bucket reference.
    ///
    /// By default the adapter uses the upstream builder defaults and reads no
    /// `GOOGLE_*` variable. Setting [`ENV_CONFIG_OPT_IN`] to `true` opts in
    /// to the `GOOGLE_*` configuration the upstream builder understands, for
    /// example `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT`,
    /// `GOOGLE_SERVICE_ACCOUNT_KEY`, and `GOOGLE_PROXY_URL`. With the opt-in,
    /// the unprefixed `SERVICE_ACCOUNT` alias is still ignored, and the bucket
    /// argument always takes precedence over `GOOGLE_BUCKET`.
    ///
    /// Unauthenticated access (`disable_oauth`), invalid certificates, and
    /// plain HTTP are accepted only together with an explicit non-default
    /// endpoint: a `gcs_base_url` in the service-account key that names a
    /// host other than `storage.googleapis.com`, such as a storage emulator.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty bucket, an invalid opt-in value, an
    /// insecure setting without an endpoint override, or an invalid GCS
    /// configuration.
    pub fn new(bucket: &str) -> Result<Self> {
        Self::from_env_vars(bucket, std::env::vars_os())
    }

    fn from_env_vars<I>(bucket: &str, vars: I) -> Result<Self>
    where
        I: IntoIterator<Item = (OsString, OsString)>,
    {
        let bucket = normalize_bucket(bucket)?;
        let builder = configured_gcs_builder(&bucket, vars)?;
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

/// Environment variable that opts the GCS adapter in to `GOOGLE_*`
/// configuration. Accepted values are `true` and `false`; unset means `false`.
pub const ENV_CONFIG_OPT_IN: &str = "ARCO_GCS_USE_ENV_CONFIG";

/// Host of the production endpoint the upstream builder uses by default.
const DEFAULT_GCS_HOST: &str = "storage.googleapis.com";

/// Builds the GCS client configuration.
///
/// Without the [`ENV_CONFIG_OPT_IN`] opt-in this is exactly the upstream
/// default builder, so ambient credentials such as an `external_account`
/// `GOOGLE_APPLICATION_CREDENTIALS` file keep their previous (ignored)
/// precedence. With the opt-in it mirrors `GoogleCloudStorageBuilder::from_env`
/// but reads from the supplied variables, so tests never mutate the process
/// environment, and it skips the unprefixed `SERVICE_ACCOUNT` alias, which is
/// too generic a name to treat as a credential path. Unknown `GOOGLE_*`
/// names, such as `GOOGLE_CLOUD_PROJECT`, are ignored as they are upstream.
fn configured_gcs_builder<I>(bucket: &str, vars: I) -> Result<GoogleCloudStorageBuilder>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    let vars = vars
        .into_iter()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
        .collect::<BTreeMap<_, _>>();
    if !env_config_enabled(&vars)? {
        return Ok(GoogleCloudStorageBuilder::new().with_bucket_name(bucket));
    }
    let settings = vars
        .iter()
        .filter(|(key, _)| key.starts_with("GOOGLE_"))
        .filter_map(|(key, value)| {
            let config_key = key.to_ascii_lowercase().parse::<GoogleConfigKey>().ok()?;
            Some((config_key, value.as_str()))
        })
        .collect::<Vec<_>>();
    let builder = settings
        .iter()
        .fold(GoogleCloudStorageBuilder::new(), |builder, (key, value)| {
            builder.with_config(*key, *value)
        })
        .with_bucket_name(bucket);
    reject_insecure_settings_without_endpoint(&builder, &settings)?;
    Ok(builder)
}

fn env_config_enabled(vars: &BTreeMap<String, String>) -> Result<bool> {
    match vars
        .get(ENV_CONFIG_OPT_IN)
        .map(String::as_str)
        .map(str::trim)
    {
        None => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(value) => Err(Error::InvalidInput(format!(
            "{ENV_CONFIG_OPT_IN} must be 'true' or 'false', got '{value}'"
        ))),
    }
}

/// Where a `gcs_base_url` from a service-account key points.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GcsEndpoint {
    /// The production host over HTTPS.
    Default,
    /// The production host over plain HTTP.
    DefaultOverHttp,
    /// Any other host, such as a storage emulator.
    Override,
}

fn classify_endpoint(base_url: &str) -> Result<GcsEndpoint> {
    let invalid = || {
        Error::InvalidInput(format!(
            "GCS gcs_base_url '{base_url}' must be an absolute http or https URL"
        ))
    };
    let uri = base_url.parse::<http::Uri>().map_err(|_| invalid())?;
    let scheme = uri.scheme_str().ok_or_else(invalid)?;
    let host = uri
        .host()
        .filter(|host| !host.is_empty())
        .ok_or_else(invalid)?;
    let plain_http = match scheme {
        "https" => false,
        "http" => true,
        _ => return Err(invalid()),
    };
    Ok(
        match (host.eq_ignore_ascii_case(DEFAULT_GCS_HOST), plain_http) {
            (false, _) => GcsEndpoint::Override,
            (true, false) => GcsEndpoint::Default,
            (true, true) => GcsEndpoint::DefaultOverHttp,
        },
    )
}

/// Truthiness as the upstream client options parse booleans.
fn is_truthy(value: &str) -> bool {
    ["1", "true", "on", "yes", "y"]
        .iter()
        .any(|truthy| value.trim().eq_ignore_ascii_case(truthy))
}

/// Refuses unauthenticated, invalid-certificate, and plain-HTTP settings
/// unless the service-account key names an explicit non-default endpoint.
///
/// The upstream builder honours `disable_oauth` even without `gcs_base_url`,
/// which would send empty credentials to production, so the key is inspected
/// here before the builder sees it.
fn reject_insecure_settings_without_endpoint(
    builder: &GoogleCloudStorageBuilder,
    settings: &[(GoogleConfigKey, &str)],
) -> Result<()> {
    let key = match (
        builder.get_config_value(&GoogleConfigKey::ServiceAccountKey),
        builder.get_config_value(&GoogleConfigKey::ServiceAccount),
    ) {
        (Some(key), _) => Some(key),
        (None, Some(path)) => Some(std::fs::read_to_string(&path).map_err(|error| {
            Error::storage_with_source(
                format!("failed to read GCS service account file '{path}'"),
                error,
            )
        })?),
        (None, None) => None,
    };
    // A key that is not JSON fails later in the upstream builder.
    let key = key
        .as_deref()
        .and_then(|key| serde_json::from_str::<serde_json::Value>(key).ok());
    let disable_oauth = key
        .as_ref()
        .and_then(|key| key.get("disable_oauth"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let endpoint = key
        .as_ref()
        .and_then(|key| key.get("gcs_base_url"))
        .and_then(serde_json::Value::as_str)
        .map(classify_endpoint)
        .transpose()?;
    if endpoint == Some(GcsEndpoint::Override) {
        return Ok(());
    }
    let explicitly_enabled = |wanted: ClientConfigKey| {
        settings
            .iter()
            .any(|(key, value)| *key == GoogleConfigKey::Client(wanted) && is_truthy(value))
    };
    let mut refused = Vec::new();
    if disable_oauth {
        refused.push("disable_oauth (unauthenticated access)");
    }
    if explicitly_enabled(ClientConfigKey::AllowInvalidCertificates) {
        refused.push("GOOGLE_ALLOW_INVALID_CERTIFICATES");
    }
    if explicitly_enabled(ClientConfigKey::AllowHttp)
        || endpoint == Some(GcsEndpoint::DefaultOverHttp)
    {
        refused.push("plain HTTP");
    }
    if refused.is_empty() {
        return Ok(());
    }
    Err(Error::InvalidInput(format!(
        "GCS {} requires an explicit non-default endpoint: set gcs_base_url in the \
         service-account key to a host other than {DEFAULT_GCS_HOST}, such as an emulator",
        refused.join(", ")
    )))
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
    use std::io::Write as _;
    use std::time::Duration;

    use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
    use bytes::Bytes;
    use object_store::ClientConfigKey;
    use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::{ENV_CONFIG_OPT_IN, GcsStorageBackend, configured_gcs_builder, normalize_bucket};

    fn assert_storage_backend<T: StorageBackend>() {}

    fn env(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
        pairs
            .iter()
            .map(|(key, value)| (OsString::from(key), OsString::from(value)))
            .collect()
    }

    /// Environment with the `GOOGLE_*` opt-in enabled.
    fn opted_in(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
        let mut vars = env(pairs);
        vars.push((ENV_CONFIG_OPT_IN.into(), "true".into()));
        vars
    }

    fn rejection(pairs: &[(&str, &str)]) -> String {
        GcsStorageBackend::from_env_vars("authority", opted_in(pairs))
            .expect_err("insecure setting without an endpoint override must be rejected")
            .to_string()
    }

    fn json_file(contents: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        file
    }

    /// A workload-identity-federation credential, as `google-github-actions/auth`
    /// exports it. The vendored client cannot parse this credential type.
    const EXTERNAL_ACCOUNT: &str = r#"{"type":"external_account","audience":"//iam.googleapis.com/projects/0/locations/global/workloadIdentityPools/pool/providers/provider","subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":"https://sts.googleapis.com/v1/token","credential_source":{"file":"/dev/null"}}"#;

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
        let configured = configured_gcs_builder("authority", Vec::new()).unwrap();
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
            opted_in(&[
                ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
                ("GOOGLE_APPLICATION_CREDENTIALS", "/etc/arco/adc.json"),
                ("GOOGLE_PROXY_URL", "http://proxy.internal:3128"),
                ("GOOGLE_TIMEOUT", "45s"),
                ("GOOGLE_BUCKET", "environment-bucket"),
                ("GOOGLE_CLOUD_PROJECT", "unrelated-project"),
                ("SERVICE_ACCOUNT", "/unprefixed/alias.json"),
                ("AWS_ENDPOINT", "http://127.0.0.1:9000"),
            ]),
        )
        .unwrap();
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
            opted_in(&[
                ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
                ("GOOGLE_SERVICE_ACCOUNT", "/etc/arco/service-account.json"),
            ]),
        )
        .expect_err("a key and a key path must not both be accepted");
        assert!(error.to_string().contains("failed to configure GCS bucket"));
    }

    #[test]
    fn ignores_google_environment_without_opt_in() {
        let credentials = json_file(EXTERNAL_ACCOUNT);
        let credentials_path = credentials.path().to_str().unwrap();
        let key = emulator_service_account_key("http://localhost:4443");
        for opt_in in [None, Some("false"), Some(" FALSE ")] {
            let mut pairs = vec![
                ("GOOGLE_APPLICATION_CREDENTIALS", credentials_path),
                ("GOOGLE_SERVICE_ACCOUNT_KEY", key.as_str()),
                ("GOOGLE_ALLOW_INVALID_CERTIFICATES", "true"),
                ("GOOGLE_PROXY_URL", "http://proxy.internal:3128"),
            ];
            pairs.extend(opt_in.map(|value| (ENV_CONFIG_OPT_IN, value)));
            let configured = configured_gcs_builder("authority", env(&pairs)).unwrap();
            let upstream = GoogleCloudStorageBuilder::new().with_bucket_name("authority");
            for config_key in CONFIG_KEYS.into_iter().chain([GoogleConfigKey::Client(
                ClientConfigKey::AllowInvalidCertificates,
            )]) {
                assert_eq!(
                    configured.get_config_value(&config_key),
                    upstream.get_config_value(&config_key),
                    "{opt_in:?}: {config_key:?} must keep the upstream default"
                );
            }
            // Construction must match the pre-opt-in adapter, which built the
            // upstream default builder and never read the external_account file.
            let base = GoogleCloudStorageBuilder::new()
                .with_bucket_name("authority")
                .build();
            let current = GcsStorageBackend::from_env_vars("authority", env(&pairs));
            assert_eq!(
                current.is_ok(),
                base.is_ok(),
                "{opt_in:?}: construction diverged from base: {current:?} vs {base:?}"
            );
        }
    }

    #[test]
    fn opt_in_forwards_application_credentials() {
        let credentials = json_file(EXTERNAL_ACCOUNT);
        let error = GcsStorageBackend::from_env_vars(
            "authority",
            opted_in(&[(
                "GOOGLE_APPLICATION_CREDENTIALS",
                credentials.path().to_str().unwrap(),
            )]),
        )
        .expect_err("the vendored client cannot use an external_account credential");
        assert!(error.to_string().contains("failed to configure GCS bucket"));
    }

    #[test]
    fn opt_in_value_must_be_true_or_false() {
        for value in ["yes", "1", ""] {
            let error =
                GcsStorageBackend::from_env_vars("authority", env(&[(ENV_CONFIG_OPT_IN, value)]))
                    .expect_err("an ambiguous opt-in value must be rejected");
            assert!(error.to_string().contains(ENV_CONFIG_OPT_IN), "{error}");
        }
    }

    #[test]
    fn rejects_disable_oauth_without_endpoint_override() {
        let key =
            r#"{"disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}"#;
        let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", key)]);
        assert!(message.contains("disable_oauth"), "{message}");
        assert!(
            message.contains("explicit non-default endpoint"),
            "{message}"
        );
    }

    #[test]
    fn rejects_disable_oauth_with_default_endpoint() {
        let message = rejection(&[(
            "GOOGLE_SERVICE_ACCOUNT_KEY",
            &emulator_service_account_key("https://storage.googleapis.com"),
        )]);
        assert!(message.contains("disable_oauth"), "{message}");
    }

    #[test]
    fn rejects_disable_oauth_from_service_account_file_without_endpoint_override() {
        let file = json_file(
            r#"{"disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}"#,
        );
        let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT", file.path().to_str().unwrap())]);
        assert!(message.contains("disable_oauth"), "{message}");
    }

    #[test]
    fn rejects_invalid_certificates_without_endpoint_override() {
        let message = rejection(&[("GOOGLE_ALLOW_INVALID_CERTIFICATES", "true")]);
        assert!(
            message.contains("GOOGLE_ALLOW_INVALID_CERTIFICATES"),
            "{message}"
        );
        assert!(
            message.contains("explicit non-default endpoint"),
            "{message}"
        );
    }

    #[test]
    fn rejects_plain_http_without_endpoint_override() {
        let message = rejection(&[("GOOGLE_ALLOW_HTTP", "true")]);
        assert!(message.contains("plain HTTP"), "{message}");
        let key = r#"{"gcs_base_url":"http://storage.googleapis.com","client_email":"","private_key":"","private_key_id":""}"#;
        let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", key)]);
        assert!(message.contains("plain HTTP"), "{message}");
    }

    #[test]
    fn rejects_malformed_endpoint_override() {
        for base_url in ["localhost:4443", "ftp://localhost:4443", "/storage"] {
            let message = rejection(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(base_url),
            )]);
            assert!(message.contains("absolute http or https URL"), "{message}");
        }
    }

    #[test]
    fn accepts_insecure_settings_with_explicit_endpoint() {
        let key = emulator_service_account_key("http://localhost:4443");
        let backend = GcsStorageBackend::from_env_vars(
            "authority",
            opted_in(&[
                ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
                ("GOOGLE_ALLOW_INVALID_CERTIFICATES", "true"),
                ("GOOGLE_ALLOW_HTTP", "true"),
            ]),
        );
        assert!(backend.is_ok(), "{backend:?}");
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
            opted_in(&[(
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
