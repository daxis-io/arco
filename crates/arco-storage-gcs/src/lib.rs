//! Google Cloud Storage adapter for Arco storage contracts.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::ffi::{OsStr, OsString};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, Result};
use arco_storage_object_store::{
    ObjectStoreBackend, exact_provider_version, no_automatic_request_retries,
};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::signer::Signer as ObjectStoreSigner;
use object_store::{ClientConfigKey, ClientOptions, DynObjectStore};

/// Google Cloud Storage implementation of the Arco storage contract.
#[derive(Debug, Clone)]
pub struct GcsStorageBackend {
    bucket: String,
    inner: ObjectStoreBackend,
}

impl GcsStorageBackend {
    /// Creates a Google Cloud Storage adapter from a bucket name or
    /// `gs://`/`gcs://` bucket reference.
    ///
    /// By default the adapter uses the upstream builder defaults and reads no
    /// `GOOGLE_*` variable. Setting [`ENV_CONFIG_OPT_IN`] to `true` opts in
    /// to the adapter's credential, bucket and HTTP settings, including
    /// `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT`,
    /// `GOOGLE_SERVICE_ACCOUNT_KEY`, and `GOOGLE_PROXY_URL`. The opt-in is
    /// read first; without it no other variable is read. With the opt-in, the
    /// unprefixed `SERVICE_ACCOUNT` alias is still ignored, the bucket
    /// argument always takes precedence over `GOOGLE_BUCKET`, and a `GOOGLE_*`
    /// name or value that is not valid UTF-8 is refused.
    ///
    /// A service-account key, inline or in a file, must be a JSON object, and
    /// at most one key source may be set. A key file is read once, and every
    /// internal client receives the same bytes.
    ///
    /// Unauthenticated access (`disable_oauth`), invalid certificates, and
    /// plain HTTP are accepted only together with an explicit non-production
    /// endpoint: a `gcs_base_url` in the service-account key whose host is
    /// outside `googleapis.com`, such as a storage emulator.
    ///
    /// Compare-and-swap writes match the object generation in the version
    /// token. A token whose generation is missing or is not a positive signed
    /// 64-bit integer cannot match any object: it is answered as a failed
    /// precondition with the current version read back, and the write is not
    /// sent.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty bucket, an invalid opt-in value, a
    /// malformed or ambiguous service-account key, an invalid `gcs_base_url`,
    /// an insecure setting without an endpoint override, or an invalid GCS
    /// configuration.
    pub fn new(bucket: &str) -> Result<Self> {
        Self::from_env(
            bucket,
            std::env::var_os(ENV_CONFIG_OPT_IN).as_deref(),
            std::env::vars_os,
        )
    }

    /// Creates a bucket-bound adapter with an explicit production service-account key.
    ///
    /// Uses authenticated HTTPS with certificate validation and skips discovery
    /// of application default credentials.
    ///
    /// # Errors
    ///
    /// Rejects invalid buckets, malformed keys, endpoint overrides, and insecure options.
    pub fn with_service_account_key(bucket: &str, key: &str) -> Result<Self> {
        let inspection = inspect_service_account_key(key)?;
        if inspection.endpoint.is_some()
            || inspection.disable_oauth
            || inspection.insecure_client_options
        {
            return Err(Error::InvalidInput(
                "explicit GCS service-account keys forbid endpoint overrides and insecure options"
                    .into(),
            ));
        }
        let bucket = normalize_bucket(bucket)?;
        let builder = GoogleCloudStorageBuilder::new()
            .with_bucket_name(&bucket)
            .with_service_account_key(key)
            .with_client_options(
                ClientOptions::new()
                    .with_allow_http(false)
                    .with_no_redirects(),
            );
        Self::build(bucket, builder)
    }

    /// Creates an unauthenticated HTTP adapter for a numeric loopback test endpoint.
    ///
    /// Available to tests via the `test-utils` feature. The caller supplies a
    /// listener address and the adapter uses a synthetic, non-signing key.
    ///
    /// # Errors
    ///
    /// Rejects non-loopback addresses, port zero, and invalid bucket configuration.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_loopback_tests(bucket: &str, addr: std::net::SocketAddr) -> Result<Self> {
        if !addr.ip().is_loopback() || addr.port() == 0 {
            return Err(Error::InvalidInput(
                "GCS test endpoint must be a loopback address with a nonzero port".into(),
            ));
        }
        let key = serde_json::json!({
            "gcs_base_url": format!("http://{addr}"),
            "disable_oauth": true,
            "client_email": "",
            "private_key": "",
            "private_key_id": ""
        });
        let bucket = normalize_bucket(bucket)?;
        let builder = GoogleCloudStorageBuilder::new()
            .with_bucket_name(&bucket)
            .with_service_account_key(key.to_string())
            .with_client_options(
                ClientOptions::new()
                    .with_allow_http(true)
                    .with_no_redirects(),
            );
        Self::build(bucket, builder)
    }

    /// Returns the bucket name this adapter is configured to access.
    pub fn bucket_name(&self) -> &str {
        &self.bucket
    }

    /// Reads a complete object up to `max_bytes` and its generation from one GET.
    ///
    /// Pass the returned `ObjectMeta::version` unchanged to
    /// [`WritePrecondition::MatchesVersion`] for a write to the same object.
    ///
    /// # Errors
    ///
    /// Returns an error if the object is missing, the GET fails, the size bound
    /// is exceeded, or the response lacks a valid positive GCS generation.
    pub async fn get_bounded_with_generation(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.inner
            .get_bounded_with_generation(path, max_bytes)
            .await
    }

    /// Extracts the provider generation from a token issued by a bounded generation read.
    ///
    /// Only use tokens from this adapter's coherent read. The generation is opaque.
    #[must_use]
    pub fn observed_generation(read_token: &str) -> Option<String> {
        exact_provider_version(read_token)
    }

    fn from_env<F, I>(bucket: &str, opt_in: Option<&OsStr>, vars: F) -> Result<Self>
    where
        F: FnOnce() -> I,
        I: IntoIterator<Item = (OsString, OsString)>,
    {
        let bucket = normalize_bucket(bucket)?;
        let builder = gcs_builder_from_env(&bucket, opt_in, vars)?;
        Self::build(bucket, builder)
    }

    fn build(bucket: String, builder: GoogleCloudStorageBuilder) -> Result<Self> {
        let builder = per_key_delete(builder);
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
            bucket,
            inner: ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
                store,
                conditional_write_store,
                Some(signer),
            )
            .with_generation_preconditions(),
        })
    }
}

/// Environment variable that opts the GCS adapter in to `GOOGLE_*`
/// configuration. Accepted values are `true` and `false`; unset means `false`.
pub const ENV_CONFIG_OPT_IN: &str = "ARCO_GCS_USE_ENV_CONFIG";

/// Domain of Google's production storage endpoints. It covers the upstream
/// default `storage.googleapis.com` and the Private Google Access hosts
/// `private.googleapis.com` and `restricted.googleapis.com`.
const PRODUCTION_DOMAIN: &str = "googleapis.com";

/// One supported GCS environment setting.
#[derive(Debug)]
struct GoogleSetting {
    name: String,
    key: GoogleConfigKey,
    value: String,
}

/// Builds the GCS client configuration.
///
/// The opt-in is decided before `vars` is called. Without it no other
/// variable is read and the result is exactly the upstream default builder,
/// so ambient credentials such as an `external_account`
/// `GOOGLE_APPLICATION_CREDENTIALS` file keep their previous (ignored)
/// precedence.
fn gcs_builder_from_env<F, I>(
    bucket: &str,
    opt_in: Option<&OsStr>,
    vars: F,
) -> Result<GoogleCloudStorageBuilder>
where
    F: FnOnce() -> I,
    I: IntoIterator<Item = (OsString, OsString)>,
{
    if !env_config_enabled(opt_in)? {
        return Ok(GoogleCloudStorageBuilder::new().with_bucket_name(bucket));
    }
    configured_gcs_builder(bucket, &google_settings(vars())?)
}

fn env_config_enabled(opt_in: Option<&OsStr>) -> Result<bool> {
    let Some(raw) = opt_in else {
        return Ok(false);
    };
    let value = raw.to_str().map(str::trim).ok_or_else(|| {
        Error::InvalidInput(format!(
            "{ENV_CONFIG_OPT_IN} must be 'true' or 'false', got a value that is not valid UTF-8"
        ))
    })?;
    if value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(Error::InvalidInput(format!(
            "{ENV_CONFIG_OPT_IN} must be 'true' or 'false', got '{value}'"
        )))
    }
}

/// Maps the opt-in environment contract independently of the upstream parser.
/// In particular, only the inspected service-account key may override the endpoint.
fn google_config_key(name: &str) -> Option<GoogleConfigKey> {
    let suffix = name.strip_prefix("GOOGLE_")?.to_ascii_lowercase();
    Some(match suffix.as_str() {
        "service_account" | "service_account_path" => GoogleConfigKey::ServiceAccount,
        "service_account_key" => GoogleConfigKey::ServiceAccountKey,
        "bucket" | "bucket_name" => GoogleConfigKey::Bucket,
        "application_credentials" => GoogleConfigKey::ApplicationCredentials,
        key => GoogleConfigKey::Client(match key {
            "allow_http" => ClientConfigKey::AllowHttp,
            "allow_invalid_certificates" => ClientConfigKey::AllowInvalidCertificates,
            "connect_timeout" => ClientConfigKey::ConnectTimeout,
            "default_content_type" => ClientConfigKey::DefaultContentType,
            "http1_only" => ClientConfigKey::Http1Only,
            "http2_only" => ClientConfigKey::Http2Only,
            "http2_keep_alive_interval" => ClientConfigKey::Http2KeepAliveInterval,
            "http2_keep_alive_timeout" => ClientConfigKey::Http2KeepAliveTimeout,
            "http2_keep_alive_while_idle" => ClientConfigKey::Http2KeepAliveWhileIdle,
            "http2_max_frame_size" => ClientConfigKey::Http2MaxFrameSize,
            "pool_idle_timeout" => ClientConfigKey::PoolIdleTimeout,
            "pool_max_idle_per_host" => ClientConfigKey::PoolMaxIdlePerHost,
            "proxy_url" => ClientConfigKey::ProxyUrl,
            "proxy_ca_certificate" => ClientConfigKey::ProxyCaCertificate,
            "proxy_excludes" => ClientConfigKey::ProxyExcludes,
            "timeout" => ClientConfigKey::Timeout,
            "user_agent" => ClientConfigKey::UserAgent,
            _ => return None,
        }),
    })
}

/// Validate the UTF-8 of every prefixed name and value, including ignored settings.
fn google_settings<I>(vars: I) -> Result<Vec<GoogleSetting>>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    let mut settings = Vec::new();
    for (name, value) in vars {
        if !name.as_encoded_bytes().starts_with(b"GOOGLE_") {
            continue;
        }
        let name = name.into_string().map_err(|name| {
            Error::InvalidInput(format!(
                "GCS environment variable name '{}' is not valid UTF-8",
                name.to_string_lossy()
            ))
        })?;
        let value = value.into_string().map_err(|_| {
            Error::InvalidInput(format!(
                "GCS environment variable {name} is not valid UTF-8"
            ))
        })?;
        if let Some(key) = google_config_key(&name) {
            settings.push(GoogleSetting { name, key, value });
        }
    }
    settings.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(settings)
}

/// Arco deletes GCS objects with one XML API `DELETE` per key, for single keys and
/// streams alike, as with `object_store` 0.11. Upstream 0.14 sends streamed deletes
/// through the JSON API batch endpoint unless bulk delete is disabled; its default
/// stays unchanged for other users of the upstream builder.
fn per_key_delete(builder: GoogleCloudStorageBuilder) -> GoogleCloudStorageBuilder {
    builder.with_disable_bulk_delete(true)
}

fn configured_gcs_builder(
    bucket: &str,
    settings: &[GoogleSetting],
) -> Result<GoogleCloudStorageBuilder> {
    let key = service_account_key(settings)?;
    let inspection = key
        .as_deref()
        .map(inspect_service_account_key)
        .transpose()?
        .unwrap_or_default();
    reject_insecure_settings_without_endpoint(&inspection, settings)?;
    // A key whose gcs_base_url had its trailing '/' removed is handed on in its
    // re-serialized form, so the clients see exactly what was validated.
    let key = inspection.rewritten_key.or(key);
    let builder = settings
        .iter()
        .filter(|setting| {
            !matches!(
                setting.key,
                GoogleConfigKey::ServiceAccount | GoogleConfigKey::ServiceAccountKey
            )
        })
        .fold(GoogleCloudStorageBuilder::new(), |builder, setting| {
            builder.with_config(setting.key, setting.value.as_str())
        });
    let builder = match key {
        Some(key) => builder.with_service_account_key(key),
        None => builder,
    };
    Ok(builder.with_bucket_name(bucket))
}

/// Resolves the one service-account key every client will use.
///
/// The upstream builder takes a key or a key-file path, and it reopens the
/// path on every build. Arco reads the file once here and hands the same
/// bytes to the guard and to every client, so a key rotated between builds
/// cannot slip past the guard.
fn service_account_key(settings: &[GoogleSetting]) -> Result<Option<String>> {
    let source = |wanted: GoogleConfigKey| -> Result<Option<&GoogleSetting>> {
        let mut matching = settings.iter().filter(|setting| setting.key == wanted);
        let Some(first) = matching.next() else {
            return Ok(None);
        };
        if let Some(other) = matching.find(|setting| setting.value != first.value) {
            return Err(Error::InvalidInput(format!(
                "GCS {} and {} name different service-account sources; set only one",
                first.name, other.name
            )));
        }
        Ok(Some(first))
    };
    match (
        source(GoogleConfigKey::ServiceAccountKey)?,
        source(GoogleConfigKey::ServiceAccount)?,
    ) {
        (Some(key), Some(path)) => Err(Error::InvalidInput(format!(
            "GCS {} and {} are both set; set only one service-account source",
            key.name, path.name
        ))),
        (Some(key), None) => Ok(Some(key.value.clone())),
        (None, Some(path)) => std::fs::read_to_string(&path.value)
            .map(Some)
            .map_err(|error| {
                Error::storage_with_source(
                    format!(
                        "failed to read the GCS service account file named by {}",
                        path.name
                    ),
                    error,
                )
            }),
        (None, None) => Ok(None),
    }
}

/// The service-account key fields that decide whether insecure settings are
/// allowed.
#[derive(Debug, Default)]
struct KeyInspection {
    disable_oauth: bool,
    insecure_client_options: bool,
    endpoint: Option<GcsEndpoint>,
    /// The key re-serialized with its trailing-slash-free `gcs_base_url`,
    /// when the original `gcs_base_url` ended with one `/`.
    rewritten_key: Option<String>,
}

/// A JSON object whose field names are all distinct.
///
/// `serde_json::Value` keeps the last of repeated fields, while the vendored
/// typed deserializer rejects them. Refusing them here keeps both readings
/// identical, including after Arco re-serializes a key.
struct DistinctFieldObject(serde_json::Map<String, serde_json::Value>);

impl<'de> serde::Deserialize<'de> for DistinctFieldObject {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ObjectVisitor;

        impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
            type Value = DistinctFieldObject;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut fields = serde_json::Map::new();
                while let Some(name) = map.next_key::<String>()? {
                    let value = map.next_value::<serde_json::Value>()?;
                    if fields.contains_key(&name) {
                        return Err(serde::de::Error::custom(format_args!(
                            "repeats field '{name}'"
                        )));
                    }
                    fields.insert(name, value);
                }
                Ok(DistinctFieldObject(fields))
            }
        }

        deserializer.deserialize_map(ObjectVisitor)
    }
}

/// Reads `disable_oauth` and `gcs_base_url` as the vendored typed
/// deserializer will.
///
/// That deserializer also accepts a positional JSON array, which can set
/// `disable_oauth` without naming any field, so only a JSON object with
/// distinct field names is accepted. A guard field of the wrong type is
/// refused rather than skipped.
fn inspect_service_account_key(key: &str) -> Result<KeyInspection> {
    let invalid = |reason: &str| Error::InvalidInput(format!("GCS service-account key {reason}"));
    let DistinctFieldObject(fields) = serde_json::from_str(key).map_err(|error| {
        invalid(&format!(
            "must be a JSON object with distinct field names: {error}"
        ))
    })?;
    let disable_oauth = match fields.get("disable_oauth") {
        None => false,
        Some(serde_json::Value::Bool(flag)) => *flag,
        Some(_) => return Err(invalid("field disable_oauth must be a boolean")),
    };
    let (endpoint, rewritten_key) = match fields.get("gcs_base_url") {
        None | Some(serde_json::Value::Null) => (None, None),
        Some(serde_json::Value::String(base_url)) => {
            let (endpoint, normalized) = validate_endpoint(base_url)?;
            let rewritten_key = if normalized == base_url {
                None
            } else {
                let mut fields = fields.clone();
                fields.insert(
                    "gcs_base_url".to_string(),
                    serde_json::Value::String(normalized.to_string()),
                );
                Some(
                    serde_json::to_string(&serde_json::Value::Object(fields)).map_err(|error| {
                        Error::storage_with_source("failed to re-serialize GCS key", error)
                    })?,
                )
            };
            (Some(endpoint), rewritten_key)
        }
        Some(_) => return Err(invalid("field gcs_base_url must be a string")),
    };
    // These JSON fields do not configure the upstream client. Refuse them on
    // the explicit production path to keep this key format fail-closed.
    let insecure_client_options = ["allow_http", "allow_invalid_certificates"]
        .into_iter()
        .any(|name| {
            fields
                .get(name)
                .is_some_and(|value| value.as_bool() != Some(false))
        });
    Ok(KeyInspection {
        disable_oauth,
        insecure_client_options,
        endpoint,
        rewritten_key,
    })
}

/// Where a `gcs_base_url` from a service-account key points.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GcsEndpoint {
    /// A production host over HTTPS.
    Production,
    /// A production host over plain HTTP.
    ProductionOverHttp,
    /// Any other host, such as a storage emulator.
    Override,
}

/// Validates `gcs_base_url` and returns where it points plus the base URL
/// the client should use.
///
/// The vendored client appends `/<bucket>/<object>` to the raw string, while
/// `url` (the parser the HTTP client uses) trims surrounding whitespace,
/// drops tabs and newlines, and normalizes the authority. So a base URL is
/// accepted only if appending a path cannot change its meaning:
///
/// - it has no control characters and no surrounding whitespace;
/// - it has no userinfo, query, or fragment;
/// - it equals its own `url` serialization except for host letter case and
///   one trailing `/`.
///
/// One trailing `/` is accepted and removed from the returned base URL, since
/// keeping it would make the client request `//<bucket>/<object>`.
///
/// For the production check, `url` has already lowercased the host, and one
/// trailing root dot is ignored, because `storage.googleapis.com.` resolves to
/// the same production host. An out-of-range port fails parsing.
fn validate_endpoint(base_url: &str) -> Result<(GcsEndpoint, &str)> {
    let invalid = |reason: &dyn std::fmt::Display| {
        Error::InvalidInput(format!(
            "GCS gcs_base_url is not a valid http or https endpoint: {reason}"
        ))
    };
    if base_url.chars().any(char::is_control) {
        return Err(invalid(&"it contains a control character"));
    }
    if base_url.trim() != base_url {
        return Err(invalid(&"it has leading or trailing whitespace"));
    }
    let url = url::Url::parse(base_url).map_err(|error| invalid(&error))?;
    let plain_http = match url.scheme() {
        "https" => false,
        "http" => true,
        scheme => return Err(invalid(&format_args!("unsupported scheme '{scheme}'"))),
    };
    if !url.username().is_empty() || url.password().is_some() {
        return Err(invalid(&"it must not contain userinfo"));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(invalid(&"it must not contain a query or fragment"));
    }
    let normalized = base_url.strip_suffix('/').unwrap_or(base_url);
    if normalized.ends_with('/') {
        return Err(invalid(&"it must not end with more than one '/'"));
    }
    if !matches_serialization(normalized, url.as_str()) {
        return Err(invalid(&format_args!(
            "it is not in canonical form; write it as '{}'",
            url.as_str().strip_suffix('/').unwrap_or(url.as_str())
        )));
    }
    let production = match url.host() {
        Some(url::Host::Domain(domain)) => {
            is_production_domain(domain).ok_or_else(|| invalid(&"empty label in host"))?
        }
        Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)) => false,
        None => return Err(invalid(&"missing host")),
    };
    let endpoint = match (production, plain_http) {
        (false, _) => GcsEndpoint::Override,
        (true, false) => GcsEndpoint::Production,
        (true, true) => GcsEndpoint::ProductionOverHttp,
    };
    Ok((endpoint, normalized))
}

/// Compares a trailing-slash-free base URL with its `url` serialization,
/// allowing only the host's letter case to differ.
///
/// Userinfo, query, and fragment are already refused, so both strings are
/// `scheme://host[:port][/path]`: the scheme and path must match exactly.
fn matches_serialization(normalized: &str, serialized: &str) -> bool {
    let serialized = serialized.strip_suffix('/').unwrap_or(serialized);
    if !normalized.eq_ignore_ascii_case(serialized) {
        return false;
    }
    let Some(authority_start) = serialized.find("://").map(|index| index + 3) else {
        return false;
    };
    let path_start = serialized
        .get(authority_start..)
        .and_then(|rest| rest.find('/'))
        .map_or(serialized.len(), |index| authority_start + index);
    normalized.get(..authority_start) == serialized.get(..authority_start)
        && normalized.get(path_start..) == serialized.get(path_start..)
}

/// Returns whether a parsed URL host is in [`PRODUCTION_DOMAIN`], after
/// removing one trailing root dot. Returns `None` for a host with an empty
/// label, such as `storage.googleapis.com..`.
fn is_production_domain(domain: &str) -> Option<bool> {
    let domain = domain.strip_suffix('.').unwrap_or(domain);
    if domain.split('.').any(str::is_empty) {
        return None;
    }
    let domain = domain.to_ascii_lowercase();
    Some(
        domain == PRODUCTION_DOMAIN
            || domain
                .strip_suffix(PRODUCTION_DOMAIN)
                .is_some_and(|prefix| prefix.ends_with('.')),
    )
}

/// Truthiness as the upstream client options parse booleans.
fn is_truthy(value: &str) -> bool {
    ["1", "true", "on", "yes", "y"]
        .iter()
        .any(|truthy| value.trim().eq_ignore_ascii_case(truthy))
}

/// Refuses unauthenticated, invalid-certificate, and plain-HTTP settings
/// unless the service-account key names an explicit non-production endpoint.
///
/// The upstream builder honours `disable_oauth` even without `gcs_base_url`,
/// which would send empty credentials to production, so the key is inspected
/// before the builder sees it.
fn reject_insecure_settings_without_endpoint(
    key: &KeyInspection,
    settings: &[GoogleSetting],
) -> Result<()> {
    if key.endpoint == Some(GcsEndpoint::Override) {
        return Ok(());
    }
    let explicitly_enabled = |wanted: ClientConfigKey| {
        settings.iter().any(|setting| {
            setting.key == GoogleConfigKey::Client(wanted) && is_truthy(&setting.value)
        })
    };
    let mut refused = Vec::new();
    if key.disable_oauth {
        refused.push("disable_oauth (unauthenticated access)");
    }
    if explicitly_enabled(ClientConfigKey::AllowInvalidCertificates) {
        refused.push("GOOGLE_ALLOW_INVALID_CERTIFICATES");
    }
    if explicitly_enabled(ClientConfigKey::AllowHttp)
        || key.endpoint == Some(GcsEndpoint::ProductionOverHttp)
    {
        refused.push("plain HTTP");
    }
    if refused.is_empty() {
        return Ok(());
    }
    Err(Error::InvalidInput(format!(
        "GCS {} requires an explicit non-production endpoint: set gcs_base_url in the \
         service-account key to a host outside {PRODUCTION_DOMAIN}, such as an emulator",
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
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
    use bytes::Bytes;
    use object_store::ClientConfigKey;
    use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    use super::{
        ENV_CONFIG_OPT_IN, GcsEndpoint, GcsStorageBackend, gcs_builder_from_env, normalize_bucket,
        per_key_delete, validate_endpoint,
    };

    type Vars = Vec<(OsString, OsString)>;

    fn assert_storage_backend<T: StorageBackend>() {}

    fn env(pairs: &[(&str, &str)]) -> Vars {
        pairs
            .iter()
            .map(|(key, value)| (OsString::from(key), OsString::from(value)))
            .collect()
    }

    /// Environment with the `GOOGLE_*` opt-in enabled.
    fn opted_in(pairs: &[(&str, &str)]) -> Vars {
        let mut vars = env(pairs);
        vars.push((ENV_CONFIG_OPT_IN.into(), "true".into()));
        vars
    }

    /// Takes the opt-in from `vars` the way `new` takes it from the process.
    fn opt_in_of(vars: &Vars) -> Option<OsString> {
        vars.iter()
            .find(|(key, _)| key == ENV_CONFIG_OPT_IN)
            .map(|(_, value)| value.clone())
    }

    fn backend(bucket: &str, vars: Vars) -> arco_core::Result<GcsStorageBackend> {
        let opt_in = opt_in_of(&vars);
        GcsStorageBackend::from_env(bucket, opt_in.as_deref(), move || vars)
    }

    fn builder(vars: Vars) -> arco_core::Result<GoogleCloudStorageBuilder> {
        let opt_in = opt_in_of(&vars);
        gcs_builder_from_env("authority", opt_in.as_deref(), move || vars)
    }

    fn rejection(pairs: &[(&str, &str)]) -> String {
        backend("authority", opted_in(pairs))
            .expect_err("the configuration must be rejected")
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

    /// Positional form of `{"private_key":"","private_key_id":"",
    /// "client_email":"","gcs_base_url":null,"disable_oauth":true}`, which the
    /// vendored typed deserializer accepts.
    const POSITIONAL_DISABLE_OAUTH_KEY: &str = r#"["","","",null,true]"#;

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

    /// Serves `statuses` in order on a numeric loopback port and returns the base URL and
    /// the raw requests received once all have been answered.
    async fn delete_loopback(
        statuses: &'static [&'static str],
    ) -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for status in statuses {
                let (mut socket, _) = listener.accept().await.unwrap();
                requests.push(read_request(&mut socket).await);
                let reply =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
            requests
        });
        (base_url, server)
    }

    fn request_lines(requests: &[String]) -> Vec<&str> {
        requests
            .iter()
            .map(|request| request.lines().next().unwrap_or_default())
            .collect()
    }

    #[tokio::test]
    async fn backend_delete_is_one_xml_delete_request() {
        let (base_url, server) = delete_loopback(&["204 No Content"]).await;
        let backend = backend(
            "gs://emulated",
            opted_in(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(&base_url),
            )]),
        )
        .unwrap();
        timeout(Duration::from_secs(5), backend.delete("authority/old.json"))
            .await
            .expect("delete reached the loopback endpoint")
            .unwrap();
        let requests = server.await.unwrap();
        assert_eq!(
            request_lines(&requests),
            ["DELETE /emulated/authority%2Fold%2Ejson HTTP/1.1"]
        );
    }

    #[tokio::test]
    async fn streamed_deletes_stay_one_xml_delete_per_key() {
        use futures::StreamExt as _;
        use object_store::{ObjectStore as _, path::Path};

        let (base_url, server) = delete_loopback(&["204 No Content", "204 No Content"]).await;
        let store = per_key_delete(
            builder(opted_in(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(&base_url),
            )]))
            .unwrap(),
        )
        .with_bucket_name("emulated")
        .build()
        .unwrap();
        let keys = vec![Ok(Path::from("a")), Ok(Path::from("b"))];
        let results = timeout(
            Duration::from_secs(5),
            store
                .delete_stream(futures::stream::iter(keys).boxed())
                .collect::<Vec<_>>(),
        )
        .await
        .expect("streamed deletes reached the loopback endpoint");
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        let mut lines = request_lines(&server.await.unwrap())
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        lines.sort();
        assert_eq!(
            lines,
            ["DELETE /emulated/a HTTP/1.1", "DELETE /emulated/b HTTP/1.1"]
        );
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
        let configured = builder(Vec::new()).unwrap();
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
    fn environment_is_not_read_without_opt_in() {
        for opt_in in [None, Some(OsString::from("false"))] {
            let result = GcsStorageBackend::from_env("authority", opt_in.as_deref(), || -> Vars {
                panic!("the environment must not be read without the opt-in")
            });
            let base = GoogleCloudStorageBuilder::new()
                .with_bucket_name("authority")
                .build();
            assert_eq!(result.is_ok(), base.is_ok(), "{opt_in:?}: {result:?}");
        }
    }

    #[test]
    fn maps_google_variables_and_ignores_unrelated_names() {
        let key = emulator_service_account_key("http://localhost:4443");
        let configured = builder(opted_in(&[
            ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
            ("GOOGLE_APPLICATION_CREDENTIALS", "/etc/arco/adc.json"),
            ("GOOGLE_PROXY_URL", "http://proxy.internal:3128"),
            ("GOOGLE_TIMEOUT", "45s"),
            ("GOOGLE_BUCKET", "environment-bucket"),
            ("GOOGLE_CLOUD_PROJECT", "unrelated-project"),
            ("SERVICE_ACCOUNT", "/unprefixed/alias.json"),
            ("AWS_ENDPOINT", "http://127.0.0.1:9000"),
        ]))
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
    fn accepted_environment_keys_keep_their_object_store_meaning() {
        for suffix in [
            "service_account",
            "service_account_path",
            "service_account_key",
            "bucket",
            "bucket_name",
            "application_credentials",
            "allow_http",
            "allow_invalid_certificates",
            "connect_timeout",
            "default_content_type",
            "http1_only",
            "http2_only",
            "http2_keep_alive_interval",
            "http2_keep_alive_timeout",
            "http2_keep_alive_while_idle",
            "http2_max_frame_size",
            "pool_idle_timeout",
            "pool_max_idle_per_host",
            "proxy_url",
            "proxy_ca_certificate",
            "proxy_excludes",
            "timeout",
            "user_agent",
        ] {
            let expected = format!("google_{suffix}")
                .parse::<GoogleConfigKey>()
                .unwrap();
            for name in [
                format!("GOOGLE_{suffix}"),
                format!("GOOGLE_{}", suffix.to_ascii_uppercase()),
            ] {
                assert_eq!(super::google_config_key(&name), Some(expected), "{name}");
            }
        }
    }

    #[test]
    fn upstream_config_additions_cannot_override_the_validated_endpoint_or_credentials() {
        // object_store 0.11.2 already ignores these keys. Delegating to its 0.14.2
        // parser would accept them, so this guard distinguishes the two paths on upgrade.
        let settings = super::google_settings(env(&[
            ("GOOGLE_BASE_URL", "https://storage.googleapis.com"),
            ("GOOGLE_BEARER_TOKEN", "unused-test-value"),
            ("GOOGLE_SKIP_SIGNATURE", "true"),
            ("GOOGLE_DISABLE_SYSTEM_CERTIFICATES", "true"),
            ("GOOGLE_RANDOMIZE_ADDRESSES", "true"),
            ("GOOGLE_READ_TIMEOUT", "3s"),
        ]))
        .unwrap();
        assert!(settings.is_empty());
    }

    #[test]
    fn rejects_ambiguous_service_account_sources() {
        let key = emulator_service_account_key("http://localhost:4443");
        let message = rejection(&[
            ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
            ("GOOGLE_SERVICE_ACCOUNT", "/etc/arco/service-account.json"),
        ]);
        assert!(message.contains("set only one"), "{message}");
        let message = rejection(&[
            ("GOOGLE_SERVICE_ACCOUNT", "/etc/arco/first.json"),
            ("GOOGLE_SERVICE_ACCOUNT_PATH", "/etc/arco/second.json"),
        ]);
        assert!(
            message.contains("different service-account sources"),
            "{message}"
        );
    }

    #[test]
    fn service_account_file_is_read_once_into_the_key() {
        let contents = emulator_service_account_key("http://localhost:4443");
        let file = json_file(&contents);
        let configured = builder(opted_in(&[(
            "GOOGLE_SERVICE_ACCOUNT",
            file.path().to_str().unwrap(),
        )]))
        .unwrap();
        assert_eq!(
            configured.get_config_value(&GoogleConfigKey::ServiceAccount),
            None,
            "the builder must not keep the path, or each build reopens the file"
        );
        assert_eq!(
            configured.get_config_value(&GoogleConfigKey::ServiceAccountKey),
            Some(contents)
        );
        // Both clients build from the bytes read once, even after the file is gone.
        drop(file);
        assert!(configured.clone().build().is_ok());
        assert!(configured.build().is_ok());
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
            let configured = builder(env(&pairs)).unwrap();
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
            let current = backend("authority", env(&pairs));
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
        let error = backend(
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
            let error = backend("authority", env(&[(ENV_CONFIG_OPT_IN, value)]))
                .expect_err("an ambiguous opt-in value must be rejected");
            assert!(error.to_string().contains(ENV_CONFIG_OPT_IN), "{error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn refuses_non_utf8_opt_in_and_google_variables() {
        use std::os::unix::ffi::OsStringExt as _;

        let not_utf8 = || OsString::from_vec(vec![0x74, 0xff]);
        let opt_in = not_utf8();
        let error = GcsStorageBackend::from_env("authority", Some(opt_in.as_os_str()), Vec::new)
            .expect_err("a non-UTF-8 opt-in must be refused, not treated as unset");
        assert!(error.to_string().contains("not valid UTF-8"), "{error}");

        for vars in [
            vec![(OsString::from("GOOGLE_PROXY_URL"), not_utf8())],
            vec![(
                OsString::from_vec(b"GOOGLE_\xffPROXY_URL".to_vec()),
                OsString::from("http://proxy.internal:3128"),
            )],
        ] {
            let error = GcsStorageBackend::from_env("authority", Some("true".as_ref()), || vars)
                .expect_err("a non-UTF-8 GOOGLE_* variable must be refused");
            assert!(error.to_string().contains("not valid UTF-8"), "{error}");
        }

        let unrelated = vec![(OsString::from("UNRELATED"), not_utf8())];
        let configured = gcs_builder_from_env("authority", Some("true".as_ref()), || unrelated);
        assert!(configured.is_ok(), "{configured:?}");
    }

    #[test]
    fn classifies_endpoint_hosts_after_url_normalization() {
        for (base_url, expected) in [
            ("https://storage.googleapis.com", GcsEndpoint::Production),
            ("https://storage.googleapis.com.", GcsEndpoint::Production),
            ("https://STORAGE.GoogleAPIs.COM", GcsEndpoint::Production),
            (
                "https://storage.googleapis.com:8443/",
                GcsEndpoint::Production,
            ),
            ("https://restricted.googleapis.com", GcsEndpoint::Production),
            ("https://googleapis.com", GcsEndpoint::Production),
            (
                "http://storage.googleapis.com.",
                GcsEndpoint::ProductionOverHttp,
            ),
            ("https://storage.googleapis.com.evil", GcsEndpoint::Override),
            ("https://evilgoogleapis.com", GcsEndpoint::Override),
            ("http://localhost:4443", GcsEndpoint::Override),
            ("http://localhost:4443/", GcsEndpoint::Override),
            ("http://127.0.0.1:4443", GcsEndpoint::Override),
            ("http://[::1]:4443", GcsEndpoint::Override),
        ] {
            assert_eq!(
                validate_endpoint(base_url).unwrap().0,
                expected,
                "{base_url}"
            );
        }
    }

    #[test]
    fn accepts_one_trailing_slash_and_removes_it() {
        for (base_url, normalized) in [
            ("http://localhost:4443", "http://localhost:4443"),
            ("http://localhost:4443/", "http://localhost:4443"),
            ("http://LocalHost:4443/", "http://LocalHost:4443"),
            (
                "http://localhost:4443/storage",
                "http://localhost:4443/storage",
            ),
            (
                "http://localhost:4443/storage/",
                "http://localhost:4443/storage",
            ),
        ] {
            assert_eq!(
                validate_endpoint(base_url).unwrap().1,
                normalized,
                "{base_url}"
            );
        }
        let configured = builder(opted_in(&[(
            "GOOGLE_SERVICE_ACCOUNT_KEY",
            &emulator_service_account_key("http://localhost:4443/"),
        )]))
        .unwrap();
        let key = configured
            .get_config_value(&GoogleConfigKey::ServiceAccountKey)
            .unwrap();
        let key: serde_json::Value = serde_json::from_str(&key).unwrap();
        assert_eq!(key["gcs_base_url"], "http://localhost:4443");
        assert_eq!(key["disable_oauth"], true);
    }

    #[test]
    fn rejects_base_urls_that_change_meaning_when_a_path_is_appended() {
        for (base_url, reason) in [
            ("http://localhost:4443 ", "leading or trailing whitespace"),
            (" http://localhost:4443", "leading or trailing whitespace"),
            (
                "http://localhost:4443\u{a0}",
                "leading or trailing whitespace",
            ),
            ("http://local\thost:4443", "control character"),
            ("http://localhost:4443\t", "control character"),
            ("http://localhost:4443\n", "control character"),
            ("http://local\nhost:4443", "control character"),
            ("http://localhost:4443\r", "control character"),
            ("http://localhost:4443?x", "query or fragment"),
            ("http://localhost:4443/?", "query or fragment"),
            ("http://localhost:4443#x", "query or fragment"),
            ("http://localhost:4443/#", "query or fragment"),
            ("http://user:pass@localhost:4443", "userinfo"),
            ("http://user@localhost:4443", "userinfo"),
            (
                "https://storage.googleapis.com@emulator.internal",
                "userinfo",
            ),
            ("http://localhost:4443//", "more than one '/'"),
            ("http://@localhost:4443", "canonical form"),
            ("HTTP://localhost:4443", "canonical form"),
            ("https://storage.googleapis.com:443", "canonical form"),
            ("https://storage%2Egoogleapis.com", "canonical form"),
            (
                "https://storage\u{ff0e}googleapis\u{ff0e}com",
                "canonical form",
            ),
            ("http://localhost:4443/a/../b", "canonical form"),
            ("http://localhost:4443/a b", "canonical form"),
            ("http:\\\\localhost:4443", "canonical form"),
            ("http://0x7f.1:4443", "canonical form"),
        ] {
            let message = validate_endpoint(base_url)
                .expect_err("a base URL whose meaning changes must be refused")
                .to_string();
            assert!(
                message.contains("not a valid http or https endpoint") && message.contains(reason),
                "{base_url:?}: {message}"
            );
            let key = serde_json::json!({
                "gcs_base_url": base_url,
                "disable_oauth": true,
                "client_email": "",
                "private_key": "",
                "private_key_id": "",
            })
            .to_string();
            let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", &key)]);
            assert!(message.contains(reason), "{base_url:?}: {message}");
        }
    }

    #[test]
    fn refuses_insecure_settings_for_production_host_spellings() {
        for base_url in [
            "https://storage.googleapis.com",
            "https://storage.googleapis.com.",
            "https://STORAGE.GOOGLEAPIS.COM",
            "https://storage.googleapis.com:8443",
            "https://restricted.googleapis.com",
        ] {
            let message = rejection(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(base_url),
            )]);
            assert!(message.contains("disable_oauth"), "{base_url}: {message}");
            assert!(
                message.contains("explicit non-production endpoint"),
                "{base_url}: {message}"
            );
        }
    }

    #[test]
    fn accepts_emulator_host_literals() {
        for base_url in [
            "http://127.0.0.1:4443",
            "http://[::1]:4443",
            "http://storage.googleapis.com.evil:4443",
        ] {
            let result = backend(
                "authority",
                opted_in(&[(
                    "GOOGLE_SERVICE_ACCOUNT_KEY",
                    &emulator_service_account_key(base_url),
                )]),
            );
            assert!(result.is_ok(), "{base_url}: {result:?}");
        }
    }

    #[test]
    fn rejects_invalid_endpoint_ports_at_construction() {
        for base_url in [
            "http://localhost:65536",
            "http://localhost:99999",
            "http://[::1]:70000",
            "http://localhost:44x3",
        ] {
            let message = rejection(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(base_url),
            )]);
            assert!(
                message.contains("not a valid http or https endpoint"),
                "{base_url}: {message}"
            );
        }
    }

    #[test]
    fn rejects_malformed_endpoint_override() {
        for base_url in [
            "localhost:4443",
            "ftp://localhost:4443",
            "/storage",
            "http://",
            "http://storage.googleapis.com..",
        ] {
            let message = rejection(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(base_url),
            )]);
            assert!(
                message.contains("not a valid http or https endpoint"),
                "{base_url}: {message}"
            );
        }
    }

    #[test]
    fn rejects_positional_array_key_that_upstream_accepts() {
        // The bypass: the vendored builder accepts the array and disables OAuth
        // without any gcs_base_url, so it would talk to production unauthenticated.
        assert!(
            GoogleCloudStorageBuilder::new()
                .with_service_account_key(POSITIONAL_DISABLE_OAUTH_KEY)
                .with_bucket_name("authority")
                .build()
                .is_ok()
        );
        let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", POSITIONAL_DISABLE_OAUTH_KEY)]);
        assert!(message.contains("must be a JSON object"), "{message}");
        let file = json_file(POSITIONAL_DISABLE_OAUTH_KEY);
        let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT", file.path().to_str().unwrap())]);
        assert!(message.contains("must be a JSON object"), "{message}");
    }

    #[test]
    fn rejects_non_object_and_invalid_json_keys() {
        for key in ["true", "null", "42", r#""key""#, "{"] {
            let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", key)]);
            assert!(
                message.contains("must be a JSON object") || message.contains("not valid JSON"),
                "{key}: {message}"
            );
        }
    }

    #[test]
    fn rejects_mistyped_guard_fields() {
        for key in [
            r#"{"disable_oauth":"true","client_email":"","private_key":"","private_key_id":""}"#,
            r#"{"disable_oauth":null,"client_email":"","private_key":"","private_key_id":""}"#,
            r#"{"gcs_base_url":42,"client_email":"","private_key":"","private_key_id":""}"#,
        ] {
            let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", key)]);
            assert!(message.contains("must be a"), "{key}: {message}");
        }
    }

    #[test]
    fn repeated_guard_fields_never_construct() {
        for key in [
            r#"{"disable_oauth":false,"disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}"#,
            r#"{"disable_oauth":true,"disable_oauth":false,"client_email":"","private_key":"","private_key_id":""}"#,
        ] {
            let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", key)]);
            assert!(
                message.contains("repeats field 'disable_oauth'"),
                "{key}: {message}"
            );
        }
    }

    #[test]
    fn explicit_production_key_rejects_endpoint_and_insecure_options() {
        for (field, value) in [
            ("gcs_base_url", serde_json::json!("http://127.0.0.1:1")),
            ("gcs_base_url", serde_json::json!("https://example.invalid")),
            (
                "gcs_base_url",
                serde_json::json!("https://storage.googleapis.com"),
            ),
            ("disable_oauth", serde_json::json!(true)),
            ("allow_http", serde_json::json!(true)),
            ("allow_invalid_certificates", serde_json::json!(true)),
        ] {
            // The guard must refuse before client construction reaches credential parsing.
            let key = serde_json::json!({field: value});
            let error = GcsStorageBackend::with_service_account_key("authority", &key.to_string())
                .expect_err("production key must refuse this field");
            assert!(
                matches!(
                    error,
                    arco_core::Error::InvalidInput(message)
                        if message == "explicit GCS service-account keys forbid endpoint overrides and insecure options"
                ),
                "{field}"
            );
        }
    }

    #[test]
    fn explicit_production_key_rejects_duplicate_and_malformed_guard_fields() {
        for (key, expected) in [
            (POSITIONAL_DISABLE_OAUTH_KEY, "must be a JSON object"),
            ("{", "must be a JSON object"),
            (
                r#"{"gcs_base_url":42}"#,
                "field gcs_base_url must be a string",
            ),
            (
                r#"{"disable_oauth":"false"}"#,
                "field disable_oauth must be a boolean",
            ),
            (
                r#"{"disable_oauth":true,"disable_oauth":false}"#,
                "repeats field 'disable_oauth'",
            ),
            (
                r#"{"gcs_base_url":"http://127.0.0.1:1","gcs_base_url":null}"#,
                "repeats field 'gcs_base_url'",
            ),
        ] {
            let error = GcsStorageBackend::with_service_account_key("authority", key)
                .expect_err("production key must refuse malformed configuration");
            assert!(
                matches!(error, arco_core::Error::InvalidInput(ref reason) if reason.contains(expected)),
                "{error}"
            );
        }
    }

    #[test]
    fn explicit_production_key_constructs_with_ephemeral_signing_key() -> arco_core::Result<()> {
        use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
        use aws_lc_rs::rsa::{KeyPair, KeySize};

        let pair = KeyPair::generate(KeySize::Rsa2048).expect("generate a test-only key");
        let der: Pkcs8V1Der<'_> = pair.as_der().expect("encode the test-only key");
        let key = serde_json::json!({
            "private_key": pem::encode(&pem::Pem::new("PRIVATE KEY", der.as_ref())),
            "private_key_id": "synthetic",
            "client_email": "service-account@example.invalid",
            "gcs_base_url": null,
            "disable_oauth": false
        });
        let backend =
            GcsStorageBackend::with_service_account_key("gs://authority", &key.to_string())?;
        assert_eq!(backend.bucket_name(), "authority");
        Ok(())
    }

    #[test]
    fn loopback_fixture_rejects_external_addresses_and_unbound_port() {
        for addr in [([192, 0, 2, 1], 80).into(), ([127, 0, 0, 1], 0).into()] {
            let error = GcsStorageBackend::for_loopback_tests("authority", addr)
                .expect_err("test client requires a bound loopback address");
            assert!(matches!(
                error,
                arco_core::Error::InvalidInput(message)
                    if message == "GCS test endpoint must be a loopback address with a nonzero port"
            ));
        }
    }

    #[test]
    fn rejects_disable_oauth_without_endpoint_override() {
        let key =
            r#"{"disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}"#;
        let message = rejection(&[("GOOGLE_SERVICE_ACCOUNT_KEY", key)]);
        assert!(message.contains("disable_oauth"), "{message}");
        assert!(
            message.contains("explicit non-production endpoint"),
            "{message}"
        );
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
            message.contains("explicit non-production endpoint"),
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
    fn accepts_insecure_settings_with_explicit_endpoint() {
        let key = emulator_service_account_key("http://localhost:4443");
        let result = backend(
            "authority",
            opted_in(&[
                ("GOOGLE_SERVICE_ACCOUNT_KEY", &key),
                ("GOOGLE_ALLOW_INVALID_CERTIFICATES", "true"),
                ("GOOGLE_ALLOW_HTTP", "true"),
            ]),
        );
        assert!(result.is_ok(), "{result:?}");
    }

    /// Drives one conditional PUT and one HEAD through the adapter against a
    /// loopback server whose address is followed by `base_url_suffix`, and
    /// returns the raw requests the server received.
    async fn loopback_requests(base_url_suffix: &str) -> Vec<String> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}{base_url_suffix}", listener.local_addr().unwrap());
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

        let backend = backend(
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
        server.await.unwrap()
    }

    fn assert_emulator_requests(requests: &[String]) {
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

    #[tokio::test]
    async fn emulator_key_redirects_requests_without_oauth() {
        assert_emulator_requests(&loopback_requests("").await);
    }

    #[tokio::test]
    async fn emulator_base_url_trailing_slash_keeps_request_paths() {
        assert_emulator_requests(&loopback_requests("/").await);
    }

    /// The generation of the object served by [`serve_generation_match`],
    /// a microsecond timestamp like the generations GCS issues.
    const GENERATION: i64 = 1_700_000_000_000_042;

    /// Serves one object at `generation` (`None` when it does not exist) on
    /// the XML API and records each request as its method plus any
    /// `x-goog-if-generation-match` value. A conditional PUT with a value
    /// that is not a 64-bit integer gets 400, as GCS is expected to answer.
    /// Otherwise `0` succeeds only when the object does not exist, and any
    /// other value must equal the generation, else 412.
    async fn serve_generation_match(
        listener: TcpListener,
        mut generation: Option<i64>,
        requests: Arc<Mutex<Vec<String>>>,
    ) {
        let mut body = "v2".to_string();
        let status = |status: &str| {
            format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        };
        while let Ok((mut socket, _)) = listener.accept().await {
            let request = read_request(&mut socket).await;
            let method = request.split(' ').next().unwrap_or_default().to_string();
            let condition = request
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("x-goog-if-generation-match"))
                .map(|(_, value)| value.trim().to_string());
            requests.lock().unwrap().push(
                condition
                    .as_ref()
                    .map_or_else(|| method.clone(), |value| format!("{method} {value}")),
            );
            let response = match (method.as_str(), generation) {
                ("PUT", _) => match condition.as_deref().map(str::parse::<i64>) {
                    Some(Err(_)) => status("400 Bad Request"),
                    Some(Ok(expected))
                        if (expected == 0 && generation.is_none())
                            || Some(expected) == generation =>
                    {
                        let next = generation.unwrap_or_default() + 1;
                        generation = Some(next);
                        body = request.split_once("\r\n\r\n").unwrap().1.to_string();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"current\"\r\nx-goog-generation: {next}\r\nConnection: close\r\n\r\n"
                        )
                    }
                    _ => status("412 Precondition Failed"),
                },
                ("GET" | "HEAD", Some(generation)) => {
                    let content = if method == "GET" { body.as_str() } else { "" };
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"current\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nx-goog-generation: {generation}\r\nConnection: close\r\n\r\n{content}",
                        body.len()
                    )
                }
                _ => status("404 Not Found"),
            };
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    }

    /// Starts [`serve_generation_match`] and returns an emulator-keyed
    /// adapter pointed at it, the request log, and the server task.
    async fn generation_match_backend(
        generation: Option<i64>,
    ) -> (GcsStorageBackend, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server = tokio::spawn(serve_generation_match(
            listener,
            generation,
            requests.clone(),
        ));
        (generation_loopback_backend(&base_url), requests, server)
    }

    fn generation_loopback_backend(base_url: &str) -> GcsStorageBackend {
        backend(
            "gs://emulated",
            opted_in(&[(
                "GOOGLE_SERVICE_ACCOUNT_KEY",
                &emulator_service_account_key(base_url),
            )]),
        )
        .unwrap()
    }

    /// Sends one compare-and-swap write and returns its result with the
    /// requests it caused.
    async fn compare_and_swap(
        backend: &GcsStorageBackend,
        requests: &Mutex<Vec<String>>,
        token: &str,
    ) -> (arco_core::Result<WriteResult>, Vec<String>) {
        let write = timeout(
            Duration::from_secs(5),
            backend.put(
                "authority/head.json",
                Bytes::from_static(b"v2"),
                WritePrecondition::MatchesVersion(token.to_string()),
            ),
        )
        .await
        .expect("compare-and-swap probe timed out");
        (write, std::mem::take(&mut *requests.lock().unwrap()))
    }

    fn generation_token(generation: i64) -> String {
        format!(r#"{{"e_tag":"\"current\"","version":"{generation}"}}"#)
    }

    #[tokio::test]
    async fn generation_tokens_that_cannot_match_are_losers_without_a_write() {
        let (backend, requests, server) = generation_match_backend(Some(GENERATION)).await;
        let current = generation_token(GENERATION);
        let mut failures = Vec::new();
        for token in [
            "not-a-backend-version-token",
            r#"{"e_tag":"\"current\"","version":null}"#,
            "",
            "0",
            "-1700000000000042",
            "+1700000000000042",
            "01700000000000042",
            "9223372036854775808",
        ] {
            let (write, sent) = compare_and_swap(&backend, &requests, token).await;
            let typed_loser = matches!(
                &write,
                Ok(WriteResult::PreconditionFailed { current_version })
                    if *current_version == current
            );
            if !typed_loser || sent != ["HEAD"] {
                failures.push(format!("{token:?}: {write:?} after {sent:?}"));
            }
        }
        server.abort();
        assert!(
            failures.is_empty(),
            "a token without a generation GCS could have issued must be a typed loser \
             that reads the version back and sends no write:\n{}",
            failures.join("\n")
        );
    }

    #[tokio::test]
    async fn generation_zero_does_not_create_a_missing_object() {
        let (backend, requests, server) = generation_match_backend(None).await;
        let (write, sent) = compare_and_swap(&backend, &requests, "0").await;
        server.abort();
        assert!(
            matches!(
                &write,
                Ok(WriteResult::PreconditionFailed { current_version })
                    if current_version.is_empty()
            ),
            "x-goog-if-generation-match: 0 is create-if-absent, not a compare-and-swap: \
             {write:?} after {sent:?}"
        );
        assert_eq!(sent, ["HEAD"]);
    }

    #[tokio::test]
    async fn bounded_generation_get_token_matches_put_and_rejects_same_content_replacement() {
        let (backend, requests, server) = generation_match_backend(Some(GENERATION)).await;
        let path = "authority/head.json";
        assert!(matches!(
            backend.get_bounded_with_meta(path, 2).await,
            Err(arco_core::Error::UnsupportedOperation { .. })
        ));
        let (body, meta) = timeout(
            Duration::from_secs(5),
            backend.get_bounded_with_generation(path, 2),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(body, Bytes::from_static(b"v2"));
        assert_eq!(meta.version, generation_token(GENERATION));
        assert_eq!(std::mem::take(&mut *requests.lock().unwrap()), ["GET"]);

        let (write, sent) = compare_and_swap(&backend, &requests, &meta.version).await;
        let replacement = generation_token(GENERATION + 1);
        assert!(
            matches!(&write, Ok(WriteResult::Success { version }) if *version == replacement),
            "{write:?} after {sent:?}"
        );
        assert_eq!(sent, [format!("PUT {GENERATION}")]);

        let (same_body, new_meta) = timeout(
            Duration::from_secs(5),
            backend.get_bounded_with_generation(path, 2),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(same_body, body);
        assert_eq!(new_meta.etag, meta.etag);
        assert_eq!(new_meta.version, replacement);
        assert_eq!(std::mem::take(&mut *requests.lock().unwrap()), ["GET"]);

        for stale in [meta.version, GENERATION.to_string()] {
            let (write, sent) = compare_and_swap(&backend, &requests, &stale).await;
            assert!(
                matches!(
                    &write,
                    Ok(WriteResult::PreconditionFailed { current_version })
                        if *current_version == replacement
                ),
                "{write:?} after {sent:?}"
            );
            assert_eq!(sent, [format!("PUT {GENERATION}"), "HEAD".to_string()]);
        }
        server.abort();
    }

    #[tokio::test]
    async fn bounded_generation_get_refuses_invalid_generation_and_oversize() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend =
            generation_loopback_backend(&format!("http://{}", listener.local_addr().unwrap()));
        let cases = [
            ("", 2, "no valid generation"),
            ("x-goog-generation: bad\r\n", 2, "no valid generation"),
            ("x-goog-generation: 0\r\n", 2, "no valid generation"),
            ("x-goog-generation: -1\r\n", 2, "no valid generation"),
            (
                "x-goog-generation: 9223372036854775808\r\n",
                2,
                "no valid generation",
            ),
            ("x-goog-generation: 1\r\n", 1, "exceeds bounded read limit"),
        ];
        let server = tokio::spawn(async move {
            for (generation, _, _) in cases {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_request(&mut socket).await;
                assert!(request.starts_with("GET "), "{request}");
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nETag: \"current\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n{generation}Connection: close\r\n\r\nv2"
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        for (generation, limit, expected) in cases {
            let result = timeout(
                Duration::from_secs(5),
                backend.get_bounded_with_generation("authority/head.json", limit),
            )
            .await
            .unwrap();
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains(expected),
                "{generation:?}: {error}"
            );
        }
        server.await.unwrap();
    }
}
