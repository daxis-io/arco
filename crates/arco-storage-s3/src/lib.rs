//! Amazon S3 adapter for Arco storage contracts.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, Result, ScopedStorage};
use arco_storage_object_store::{
    ObjectStoreBackend, exact_provider_version, no_automatic_request_retries,
};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::path::Path;
use object_store::signer::{Signer as ObjectStoreSigner, Url};
use object_store::{ClientConfigKey, DynObjectStore};

/// Name suffixes of S3 directory buckets and their access points. These list
/// objects in no fixed order.
const DIRECTORY_BUCKET_SUFFIXES: [&str; 2] = ["--x-s3", "--xa-s3"];

/// Exact data version observed by a bounded read of one key on one S3 adapter.
#[derive(Debug)]
pub struct S3ObjectIncarnation {
    authority: Arc<AmazonS3>,
    key: Path,
    version: String,
}

/// Outcome of an exact-version DELETE that was submitted to the transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactDeleteOutcome {
    /// S3 acknowledged the specified data version.
    Confirmed,
    /// The request may have applied. Retain the target for reconciliation.
    Indeterminate,
}

/// Amazon S3 implementation of the Arco storage contract.
#[derive(Debug, Clone)]
pub struct S3StorageBackend {
    inner: ObjectStoreBackend,
    r2_authority: Option<(String, String)>,
    exact_delete_client: Option<Arc<AmazonS3>>,
    verifies_put_body: bool,
    #[cfg(feature = "qualification")]
    qualification_listing: Option<ObjectStoreBackend>,
}

impl S3StorageBackend {
    /// Creates an Amazon S3 adapter from a bucket name or `s3://`/`s3a://`
    /// bucket reference.
    ///
    /// Credentials and endpoint configuration are read by the upstream S3
    /// builder from its standard environment.
    ///
    /// A 409 Conflict on a compare-and-swap write, which S3 can send to
    /// concurrent `If-Match` writes (`ConditionalRequestConflict`), is
    /// answered as a failed precondition with the current version read back.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty bucket or invalid S3 configuration.
    pub fn new(bucket: &str) -> Result<Self> {
        let bucket = normalize_bucket(bucket)?;
        Self::from_builder(&bucket, configured_s3_builder(&bucket))
    }

    fn from_builder(bucket: &str, builder: AmazonS3Builder) -> Result<Self> {
        let origin = r2_origin(&builder)?;
        let etag_version_tokens = origin.is_some();
        let r2_authority = origin
            .filter(|_| supports_r2_reader(&builder))
            .map(|endpoint| (endpoint, bucket.into()));
        let supports_exact_delete = reaches_regional_s3(bucket, &builder);
        let verifies_put_body = signs_put_body(bucket, &builder);
        let (s3, conditional_s3) = build_s3_clients(builder.clone(), builder, bucket)?;
        let mut backend =
            Self::from_clients(bucket, s3, conditional_s3.clone(), etag_version_tokens);
        backend.r2_authority = r2_authority;
        backend.verifies_put_body = verifies_put_body;
        backend.exact_delete_client = supports_exact_delete.then_some(conditional_s3);
        Ok(backend)
    }

    /// Reads the bytes and binds their exact provider version to the supplied physical key.
    ///
    /// The caller must supply the authorized, fully scoped key and verify the
    /// returned record bytes before using the incarnation.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported profiles, invalid keys, bounded-read
    /// failures, and responses without a usable provider version.
    pub async fn read_exact_incarnation(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, S3ObjectIncarnation)> {
        let authority = self
            .exact_delete_client
            .as_ref()
            .ok_or(Error::UnsupportedOperation {
                operation: "s3_exact_delete",
            })?;
        ScopedStorage::validate_path(path)?;
        let key = Path::from(path);
        if path.is_empty() || key.as_ref() != path {
            return Err(Error::InvalidInput(
                "exact S3 deletion requires a canonical object key".into(),
            ));
        }
        let (bytes, meta) = self.inner.get_bounded_with_meta(path, max_bytes).await?;
        let version = exact_provider_version(&meta.version).ok_or_else(|| {
            Error::InvalidInput("exact S3 deletion requires a non-null provider version".into())
        })?;
        Ok((
            bytes,
            S3ObjectIncarnation {
                authority: Arc::clone(authority),
                key,
                version,
            },
        ))
    }

    /// Sends one DELETE for the exact data version read by this adapter.
    ///
    /// Callers must establish durable intent and account for older versions
    /// becoming current before using this operation for reclamation.
    /// Reconcile indeterminate outcomes and cancelled requests before
    /// authorizing further mutations.
    ///
    /// # Errors
    ///
    /// Returns an error before dispatch for unsupported profiles, foreign
    /// incarnations, or failures preparing the signed request.
    pub async fn delete_exact_incarnation(
        &self,
        target: &S3ObjectIncarnation,
    ) -> Result<ExactDeleteOutcome> {
        let authority = self
            .exact_delete_client
            .as_ref()
            .ok_or(Error::UnsupportedOperation {
                operation: "s3_exact_delete",
            })?;
        if !Arc::ptr_eq(authority, &target.authority) {
            return Err(Error::InvalidInput(
                "exact S3 incarnation belongs to another adapter".into(),
            ));
        }
        let confirmed = authority
            .delete_version_once(&target.key, &target.version)
            .await
            .map_err(|error| {
                Error::storage_with_source("failed to prepare exact S3 delete", error)
            })?;
        Ok(if confirmed {
            ExactDeleteOutcome::Confirmed
        } else {
            ExactDeleteOutcome::Indeterminate
        })
    }

    /// Creates a qualification adapter with bounded request time and ordinary retries.
    ///
    /// Conditional writes remain single-attempt. The production constructor is unchanged.
    /// # Errors
    /// Returns an error for invalid bucket/client configuration.
    #[cfg(feature = "qualification")]
    pub fn for_qualification(bucket: &str, listing_proxy: &str) -> Result<Self> {
        let bucket = normalize_bucket(bucket)?;
        let options = object_store::ClientOptions::new()
            .with_no_redirects()
            .with_timeout(Duration::from_secs(30))
            .with_allow_http(std::env::var("AWS_ALLOW_HTTP").is_ok_and(|s| s == "true"));
        let builder = || {
            configured_s3_builder(&bucket)
                .with_client_options(options.clone())
                .with_retry(object_store::RetryConfig {
                    max_retries: 1,
                    ..Default::default()
                })
        };
        let etag_version_tokens = r2_origin(&builder())?.is_some();
        let (s3, conditional_s3) = build_s3_clients(builder(), builder(), &bucket)?;
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONNECTION,
            http::HeaderValue::from_static("close"),
        );
        let listing = configured_s3_builder(&bucket)
            .with_client_options(
                options
                    .with_http1_only()
                    .with_pool_max_idle_per_host(0)
                    .with_default_headers(headers)
                    .with_proxy_url(listing_proxy)
                    .with_proxy_excludes("169.254.169.254"),
            )
            .with_retry(object_store::RetryConfig {
                max_retries: 1,
                ..Default::default()
            })
            .build()
            .map_err(|error| {
                Error::storage_with_source("failed to configure bounded listing", error)
            })?;
        let listing_conditional_store: Arc<DynObjectStore> = conditional_s3.clone();
        let mut backend = Self::from_clients(&bucket, s3, conditional_s3, etag_version_tokens);
        let listing: Arc<DynObjectStore> = Arc::new(listing);
        let mut listing = ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
            listing,
            listing_conditional_store,
            None,
        );
        if etag_version_tokens {
            listing = listing.with_etag_version_tokens();
        }
        backend.qualification_listing = Some(listing);
        Ok(backend)
    }

    fn from_clients(
        bucket: &str,
        s3: Arc<AmazonS3>,
        conditional_s3: Arc<AmazonS3>,
        etag_version_tokens: bool,
    ) -> Self {
        let store: Arc<DynObjectStore> = s3.clone();
        let conditional_write_store: Arc<DynObjectStore> = conditional_s3;
        let signer: Arc<dyn ObjectStoreSigner> = s3;
        let mut inner = if supports_ordered_listing(bucket) {
            ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
                store,
                conditional_write_store,
                Some(signer),
            )
        } else {
            ObjectStoreBackend::new_with_conditional_write_store(
                store,
                conditional_write_store,
                Some(signer),
            )
        };
        // S3 can answer concurrent `If-Match` writes with 409.
        inner = inner.with_conditional_request_conflicts();
        if etag_version_tokens {
            inner = inner.with_etag_version_tokens();
        }
        Self {
            inner,
            r2_authority: None,
            exact_delete_client: None,
            verifies_put_body: false,
            #[cfg(feature = "qualification")]
            qualification_listing: None,
        }
    }

    /// Returns whether this S3 bucket supports bounded lexicographic listing.
    #[must_use]
    pub const fn ordered_listing_enabled(&self) -> bool {
        self.inner.ordered_listing_enabled()
    }
}

/// Returns the configured endpoint override that the S3 client will use. `None`
/// means that the client generates an AWS endpoint: the regional one, or the
/// zonal one for S3 Express.
///
/// This is the client's own rule: the S3-specific setting wins over the general
/// one, and a blank value counts as set. The client reads no endpoint from a
/// profile file and does not know `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS`.
fn effective_endpoint(builder: &AmazonS3Builder) -> Option<String> {
    builder
        .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
        .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::Endpoint))
}

/// Whether signed requests go to, and are answered by, the standard regional AWS
/// endpoint. The client puts the region and bucket into the URL unescaped, so
/// other characters there could change the host. A proxy with its own trusted CA
/// can end TLS and answer for S3.
fn reaches_regional_s3(bucket: &str, builder: &AmazonS3Builder) -> bool {
    effective_endpoint(builder).is_none()
        && builder
            .get_config_value(&AmazonS3ConfigKey::Client(
                ClientConfigKey::ProxyCaCertificate,
            ))
            .is_none()
        && [
            AmazonS3ConfigKey::SkipSignature,
            AmazonS3ConfigKey::S3Express,
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
        ]
        .into_iter()
        .all(|key| builder.get_config_value(&key).as_deref() == Some("false"))
        && builder
            .get_config_value(&AmazonS3ConfigKey::Region)
            .is_none_or(|region| {
                region.contains('-')
                    && region
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
            })
        && bucket.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        })
        && !["-s3alias", "--ol-s3", ".mrap", "--table-s3"]
            .iter()
            .chain(&DIRECTORY_BUCKET_SUFFIXES)
            .any(|suffix| bucket.ends_with(suffix))
}

/// S3 rejects a body that differs from its signed hash. Other responders may not
/// check it, so they are not trusted here.
fn signs_put_body(bucket: &str, builder: &AmazonS3Builder) -> bool {
    reaches_regional_s3(bucket, builder)
        && builder
            .get_config_value(&AmazonS3ConfigKey::UnsignedPayload)
            .as_deref()
            == Some("false")
}

const R2_SUFFIX: &str = ".r2.cloudflarestorage.com";
const INVALID_R2_ENDPOINT: &str = "invalid R2 endpoint: use the bare account origin \
    https://<32-hex-account>[.<eu|us|fedramp>].r2.cloudflarestorage.com with path-style addressing, \
    without a bucket prefix, path, userinfo, query, fragment, trailing dot or non-default port";

fn is_r2_host(host: &str) -> bool {
    let host = host.trim_end_matches('.');
    host == "r2.cloudflarestorage.com" || host.ends_with(R2_SUFFIX)
}

/// Returns the R2 account origin in the form that the client sends to: lowercase,
/// without trailing slashes or the default port.
///
/// This only classifies the builder's effective endpoint. It builds no client,
/// reads no credentials, and performs no I/O. Other builder settings are caller
/// concerns.
///
/// # Errors
///
/// Returns an error for an R2 host that is not a supported account origin.
pub fn r2_origin(builder: &AmazonS3Builder) -> Result<Option<String>> {
    let Some(endpoint) = effective_endpoint(builder) else {
        return Ok(None);
    };
    let endpoint = endpoint.to_ascii_lowercase();
    let origin = endpoint.trim_end_matches('/');
    let origin = origin.strip_suffix(":443").unwrap_or(origin);
    if let Some(prefix) = origin
        .strip_prefix("https://")
        .and_then(|host| host.strip_suffix(R2_SUFFIX))
    {
        let account = match prefix.split_once('.') {
            Some((account, "eu" | "us" | "fedramp")) => account,
            _ => prefix,
        };
        if account.len() == 32 && account.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Ok(Some(origin.to_owned()));
        }
    }

    // Check the actual host even with userinfo, a path or a trailing DNS dot.
    let url = Url::parse(&endpoint).ok();
    let host = url.as_ref().and_then(Url::host_str).unwrap_or_else(|| {
        // A missing scheme or invalid port prevents URL parsing.
        let authority = endpoint
            .split_once("://")
            .map_or(endpoint.as_str(), |(_, rest)| rest)
            .trim_start_matches('/')
            .split(['/', '?', '#'])
            .next()
            .unwrap_or_default();
        let host_port = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        host_port
            .split_once(':')
            .map_or(host_port, |(host, _)| host)
    });
    if is_r2_host(host) {
        return Err(Error::InvalidInput(INVALID_R2_ENDPOINT.into()));
    }
    Ok(None)
}

/// Checks client settings for the R2 reader profile.
///
/// Callers must also require [`r2_origin`] to return `Ok(Some(_))`. A non-R2
/// endpoint with region `auto` can satisfy the settings checked here.
///
/// A proxy CA configured on the client can terminate TLS and answer for R2.
/// This check does not inspect CA certificates in the operating system trust store.
#[must_use]
pub fn supports_r2_reader(builder: &AmazonS3Builder) -> bool {
    // In virtual-host mode the configured endpoint is the entire bucket URL,
    // so matching the account host would not identify the requested bucket.
    for key in [
        AmazonS3ConfigKey::VirtualHostedStyleRequest,
        AmazonS3ConfigKey::S3Express,
        AmazonS3ConfigKey::SkipSignature,
        AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
    ] {
        if builder.get_config_value(&key).as_deref() != Some("false") {
            return false;
        }
    }
    builder
        .get_config_value(&AmazonS3ConfigKey::Region)
        .as_deref()
        == Some("auto")
        && builder
            .get_config_value(&AmazonS3ConfigKey::Client(
                ClientConfigKey::ProxyCaCertificate,
            ))
            .is_none()
}

fn configured_s3_builder(bucket: &str) -> AmazonS3Builder {
    AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
}

fn build_s3_clients(
    normal_builder: AmazonS3Builder,
    conditional_builder: AmazonS3Builder,
    bucket: &str,
) -> Result<(Arc<AmazonS3>, Arc<AmazonS3>)> {
    let normal = Arc::new(normal_builder.build().map_err(|error| {
        Error::storage_with_source(format!("failed to configure S3 bucket '{bucket}'"), error)
    })?);
    let conditional = Arc::new(
        conditional_builder
            .with_retry(no_automatic_request_retries())
            .build()
            .map_err(|error| {
                Error::storage_with_source(
                    format!("failed to configure conditional S3 bucket '{bucket}'"),
                    error,
                )
            })?,
    );
    Ok((normal, conditional))
}

fn normalize_bucket(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("s3://")
        .or_else(|| trimmed.strip_prefix("s3a://"))
        .unwrap_or(trimmed);
    let bucket = without_scheme
        .split_once('/')
        .map_or(without_scheme, |(bucket, _)| bucket)
        .trim();
    if bucket.is_empty() {
        return Err(Error::InvalidInput(
            "S3 bucket name cannot be empty".to_string(),
        ));
    }
    Ok(bucket.to_string())
}

fn supports_ordered_listing(bucket: &str) -> bool {
    !DIRECTORY_BUCKET_SUFFIXES
        .iter()
        .any(|suffix| bucket.ends_with(suffix))
}

#[async_trait]
impl StorageBackend for S3StorageBackend {
    fn verifies_put_body(&self) -> bool {
        self.verifies_put_body
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn get_bounded_for_conditional_range(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        self.inner
            .get_bounded_for_conditional_range(path, max_bytes)
            .await
    }

    async fn get_range_if_match(
        &self,
        path: &str,
        range: Range<u64>,
        expected: &ObjectMeta,
    ) -> Result<Bytes> {
        self.inner.get_range_if_match(path, range, expected).await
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
        #[cfg(feature = "qualification")]
        if let Some(listing) = &self.qualification_listing {
            return listing.list(prefix).await;
        }
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        #[cfg(feature = "qualification")]
        if let Some(listing) = &self.qualification_listing {
            return listing.list_page(prefix, start_after, limit).await;
        }
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }

    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        self.ordered_listing_enabled()
            && self
                .r2_authority
                .as_ref()
                .is_some_and(|(configured_endpoint, configured_bucket)| {
                    configured_endpoint == endpoint && configured_bucket == bucket
                })
    }
}

#[cfg(test)]
mod tests {
    mod effective_endpoint;
    mod exact_version_delete;

    use std::fmt::Write as _;
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
    use arco_storage_object_store::ObjectStoreBackend;
    use bytes::Bytes;
    use object_store::DynObjectStore;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::{
        AmazonS3Builder, AmazonS3ConfigKey, S3StorageBackend, build_s3_clients,
        configured_s3_builder, normalize_bucket, r2_origin, signs_put_body,
        supports_ordered_listing, supports_r2_reader,
    };

    #[test]
    fn only_a_signed_body_sent_to_s3_itself_counts_as_verified() {
        let base = || AmazonS3Builder::new().with_bucket_name("body-probe");
        assert!(signs_put_body("body-probe", &base()));
        assert!(!signs_put_body(
            "body-probe",
            &base().with_unsigned_payload(true)
        ));
        assert!(!signs_put_body(
            "body-probe",
            &base().with_skip_signature(true)
        ));
        assert!(!signs_put_body(
            "body-probe",
            &base().with_endpoint("https://storage.example")
        ));
        // The setting that `AWS_ENDPOINT_URL_S3` fills.
        let key: AmazonS3ConfigKey = "aws_endpoint_url_s3".parse().unwrap();
        let elsewhere = base().with_config(key, "https://storage.example");
        assert!(!signs_put_body("body-probe", &elsewhere));
        assert!(!signs_put_body(
            "body-probe",
            &base().with_client_options(
                object_store::ClientOptions::new().with_allow_invalid_certificates(true)
            )
        ));
    }

    #[derive(Debug, Default)]
    struct RequestCounts {
        gets: AtomicUsize,
        puts: AtomicUsize,
    }

    async fn read_request(socket: &mut TcpStream) -> io::Result<String> {
        const MAX_REQUEST_BYTES: usize = 1024 * 1024;

        let mut buffer = Vec::new();
        let mut expected_length = None;
        loop {
            let read = socket.read_buf(&mut buffer).await?;
            if read == 0 {
                break;
            }
            if buffer.len() > MAX_REQUEST_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "mock S3 request exceeded test cap",
                ));
            }

            if expected_length.is_none()
                && let Some(header_end) = buffer.windows(4).position(|window| window == b"\r\n\r\n")
            {
                let headers = String::from_utf8_lossy(&buffer[..header_end]);
                let content_length = headers
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                expected_length = Some(header_end + 4 + content_length);
            }
            if expected_length.is_some_and(|expected| buffer.len() >= expected) {
                break;
            }
        }

        Ok(String::from_utf8_lossy(&buffer).into_owned())
    }

    async fn serve_retry_probe(listener: TcpListener, counts: Arc<RequestCounts>) {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let Ok(request) = read_request(&mut socket).await else {
                continue;
            };
            let request_line = request.lines().next().unwrap_or_default();
            if request_line.starts_with("GET ") {
                let attempt = counts.gets.fetch_add(1, Ordering::SeqCst) + 1;
                let response = if attempt == 1 {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .as_bytes()
                } else {
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nETag: \"read-v1\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\nvisible"
                };
                let _ = socket.write_all(response).await;
            } else if request_line.starts_with("PUT ") {
                let attempt = counts.puts.fetch_add(1, Ordering::SeqCst) + 1;
                // The first request body is consumed, but its connection is
                // closed before a response, modeling an ambiguous outcome.
                if attempt > 1 {
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"write-v2\"\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                }
            } else {
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            }
            let _ = socket.shutdown().await;
        }
    }

    /// S3's answer to an `If-Match` PUT that races another conditional write.
    const CONDITIONAL_REQUEST_CONFLICT: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>ConditionalRequestConflict</Code><Message>A conflicting conditional operation is currently in progress against this resource. Please try again.</Message><Key>head.json</Key></Error>";

    /// Answers every PUT with S3's 409 `ConditionalRequestConflict` and every
    /// HEAD with `head`, recording each request's method and `If-Match` value.
    async fn serve_conditional_conflict(
        listener: TcpListener,
        head: String,
        requests: Arc<Mutex<Vec<String>>>,
    ) {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let Ok(request) = read_request(&mut socket).await else {
                continue;
            };
            let method = request.split(' ').next().unwrap_or_default().to_string();
            let if_match = request
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("if-match"))
                .map(|(_, value)| value.trim().to_string());
            requests.lock().unwrap().push(if_match.map_or_else(
                || method.clone(),
                |etag| format!("{method} If-Match {etag}"),
            ));
            let response = match method.as_str() {
                "PUT" => format!(
                    "HTTP/1.1 409 Conflict\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{CONDITIONAL_REQUEST_CONFLICT}",
                    CONDITIONAL_REQUEST_CONFLICT.len()
                ),
                "HEAD" => head.clone(),
                _ => "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string(),
            };
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    }

    /// Answers every `ListObjectsV2` request with `body` and counts them.
    async fn serve_list_page(listener: TcpListener, body: String, counts: Arc<RequestCounts>) {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let Ok(request) = read_request(&mut socket).await else {
                continue;
            };
            let request_line = request.lines().next().unwrap_or_default();
            let response = if request_line.starts_with("GET ")
                && request_line.contains("list-type=2")
            {
                counts.gets.fetch_add(1, Ordering::SeqCst);
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            } else {
                "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string()
            };
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    }

    /// Lists the bucket root through the production S3 clients against a
    /// loopback endpoint serving `body`. Returns the listing and the number of
    /// list requests the endpoint answered.
    async fn list_loopback_page(body: String) -> (arco_core::Result<Vec<ObjectMeta>>, usize) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let counts = Arc::new(RequestCounts::default());
        let server = tokio::spawn(serve_list_page(listener, body, counts.clone()));
        let builder = || {
            configured_s3_builder("list-probe")
                .with_endpoint(&endpoint)
                .with_allow_http(true)
                .with_access_key_id("test-access-key")
                .with_secret_access_key("test-secret-key")
                .with_region("us-east-1")
        };
        let (normal, conditional) = build_s3_clients(builder(), builder(), "list-probe").unwrap();
        let backend = S3StorageBackend::from_clients("list-probe", normal, conditional, false);
        let listed = timeout(Duration::from_secs(5), backend.list(""))
            .await
            .expect("S3 list probe timed out");
        server.abort();
        (listed, counts.gets.load(Ordering::SeqCst))
    }

    /// Renders one `ListObjectsV2` page in the layout of the S3 API reference,
    /// appending `root_attributes` to the root start tag.
    fn list_objects_v2_page(root_attributes: &str, contents: &[String]) -> String {
        let key_count = contents.len();
        let contents = contents.concat();
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"{root_attributes}>
  <Name>list-probe</Name>
  <Prefix></Prefix>
  <KeyCount>{key_count}</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>false</IsTruncated>{contents}
</ListBucketResult>
"#
        )
    }

    /// Renders one `Contents` entry. `key` and `etag` are raw XML text.
    fn list_contents(key: &str, etag: &str, size: u64) -> String {
        format!(
            "
  <Contents>
    <Key>{key}</Key>
    <LastModified>2026-11-29T12:00:00.000Z</LastModified>
    <ETag>{etag}</ETag>
    <Size>{size}</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>"
        )
    }

    fn listed_identity(objects: &[ObjectMeta]) -> Vec<(&str, u64, Option<&str>)> {
        objects
            .iter()
            .map(|meta| (meta.path.as_str(), meta.size, meta.etag.as_deref()))
            .collect()
    }

    fn assert_storage_backend<T: StorageBackend>() {}

    #[test]
    fn s3_backend_implements_storage_contract() {
        assert_storage_backend::<S3StorageBackend>();
    }

    #[test]
    fn normalizes_s3_bucket_references() {
        assert_eq!(
            normalize_bucket("s3://authority/path").unwrap(),
            "authority"
        );
        assert_eq!(normalize_bucket("s3a://authority").unwrap(), "authority");
        assert_eq!(normalize_bucket("authority").unwrap(), "authority");
        assert!(normalize_bucket("  ").is_err());
    }

    #[test]
    fn directory_buckets_disable_ordered_listing() {
        assert!(supports_ordered_listing("ordinary-bucket"));
        assert!(!supports_ordered_listing("events--usw2-az1--x-s3"));
        assert!(!supports_ordered_listing("events--usw2-az1--xa-s3"));
    }

    #[test]
    fn r2_endpoints_select_etag_versions_without_changing_aws_versions() {
        let account = "0123456789abcdef0123456789abcdef";
        for endpoint in [
            format!("https://{account}.r2.cloudflarestorage.com"),
            format!("https://{account}.r2.cloudflarestorage.com/"),
        ] {
            assert!(
                r2_origin(&AmazonS3Builder::new().with_endpoint(endpoint))
                    .unwrap()
                    .is_some()
            );
        }
        for endpoint in [
            "https://s3.us-east-1.amazonaws.com",
            "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com.example.com",
            "http://127.0.0.1:9000",
        ] {
            assert!(
                r2_origin(&AmazonS3Builder::new().with_endpoint(endpoint))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn r2_reader_profile_requires_signed_path_style_and_auto_region() {
        let builder = AmazonS3Builder::new().with_region("auto");
        assert!(supports_r2_reader(&builder));
        for (key, value) in [
            (AmazonS3ConfigKey::VirtualHostedStyleRequest, "true"),
            (AmazonS3ConfigKey::S3Express, "true"),
            (AmazonS3ConfigKey::SkipSignature, "true"),
            (AmazonS3ConfigKey::Region, "us-east-1"),
        ] {
            assert!(!supports_r2_reader(
                &builder.clone().with_config(key, value)
            ));
        }
    }

    #[tokio::test]
    async fn r2_put_and_head_use_the_same_etag_version() {
        const GET_RESPONSE: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nETag: \"r2-v1\"\r\nx-amz-version-id: r2-internal-id\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\nv1";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (method, condition, response) in [
                (
                    "PUT",
                    Some("if-none-match: *"),
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"r2-v1\"\r\nx-amz-version-id: r2-internal-id\r\nConnection: close\r\n\r\n",
                ),
                (
                    "PUT",
                    Some("if-none-match: *"),
                    "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                ),
                (
                    "HEAD",
                    None,
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nETag: \"r2-v1\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n",
                ),
                ("GET", None, GET_RESPONSE),
                ("GET", None, GET_RESPONSE),
                (
                    "PUT",
                    Some("if-match: \"r2-v1\""),
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"r2-v2\"\r\nConnection: close\r\n\r\n",
                ),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_request(&mut socket).await.unwrap();
                assert!(request.starts_with(method));
                if let Some(condition) = condition {
                    assert!(request.to_ascii_lowercase().contains(condition));
                }
                if method == "GET" {
                    assert!(!request.to_ascii_lowercase().contains("\r\nrange:"));
                }
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        let builder = || {
            configured_s3_builder("r2-probe")
                .with_endpoint(&endpoint)
                .with_allow_http(true)
                .with_access_key_id("test-access-key")
                .with_secret_access_key("test-secret-key")
                .with_region("auto")
        };
        let (normal, conditional) = build_s3_clients(builder(), builder(), "r2-probe").unwrap();
        let backend = S3StorageBackend::from_clients("r2-probe", normal, conditional, true);
        let first = backend
            .put(
                "head.json",
                Bytes::from_static(b"v1"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let WriteResult::Success { version } = first else {
            panic!("initial write must succeed");
        };
        let duplicate = backend
            .put(
                "head.json",
                Bytes::from_static(b"duplicate"),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert!(
            matches!(&duplicate, WriteResult::PreconditionFailed { current_version } if current_version == &version),
            "PUT version {version:?}, duplicate {duplicate:?}"
        );
        let (bytes, meta) = backend.get_bounded_with_meta("head.json", 2).await.unwrap();
        assert_eq!(bytes, Bytes::from_static(b"v1"));
        assert_eq!(meta.version, version);
        let (bytes, meta) = backend
            .get_bounded_with_meta("head.json", usize::MAX)
            .await
            .unwrap();
        assert_eq!(bytes, Bytes::from_static(b"v1"));
        assert_eq!(
            meta.version, version,
            "GET must use the same CAS token policy as HEAD and PUT"
        );
        let updated = backend
            .put(
                "head.json",
                Bytes::from_static(b"v2"),
                WritePrecondition::MatchesVersion(meta.version),
            )
            .await
            .unwrap();
        assert!(matches!(updated, WriteResult::Success { .. }));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn conflicting_if_match_put_is_a_typed_loser_with_the_head_version() {
        struct Case {
            etag_version_tokens: bool,
            token: &'static str,
            if_match: &'static str,
            head_headers: &'static str,
            current_version: &'static str,
        }
        let cases = [
            // Another writer won the race: the loser learns its version.
            Case {
                etag_version_tokens: false,
                token: r#"{"e_tag":"\"s3-v1\"","version":"s3-v1-id"}"#,
                if_match: "\"s3-v1\"",
                head_headers: "ETag: \"s3-v2\"\r\nx-amz-version-id: s3-v2-id\r\n",
                current_version: r#"{"e_tag":"\"s3-v2\"","version":"s3-v2-id"}"#,
            },
            // S3 refused every racer: the head is unchanged, so the loser
            // reads back the version it holds and can retry.
            Case {
                etag_version_tokens: false,
                token: r#"{"e_tag":"\"s3-v1\"","version":"s3-v1-id"}"#,
                if_match: "\"s3-v1\"",
                head_headers: "ETag: \"s3-v1\"\r\nx-amz-version-id: s3-v1-id\r\n",
                current_version: r#"{"e_tag":"\"s3-v1\"","version":"s3-v1-id"}"#,
            },
            // R2 tokens carry only the ETag, the one read back included.
            Case {
                etag_version_tokens: true,
                token: r#"{"e_tag":"\"r2-v1\"","version":null}"#,
                if_match: "\"r2-v1\"",
                head_headers: "ETag: \"r2-v2\"\r\nx-amz-version-id: r2-internal-id\r\n",
                current_version: r#"{"e_tag":"\"r2-v2\"","version":null}"#,
            },
        ];
        for case in cases {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n{}Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n",
                case.head_headers
            );
            let server = tokio::spawn(serve_conditional_conflict(listener, head, requests.clone()));
            let builder = || {
                configured_s3_builder("conflict-probe")
                    .with_endpoint(&endpoint)
                    .with_allow_http(true)
                    .with_access_key_id("test-access-key")
                    .with_secret_access_key("test-secret-key")
                    .with_region("us-east-1")
            };
            let (normal, conditional) =
                build_s3_clients(builder(), builder(), "conflict-probe").unwrap();
            let backend = S3StorageBackend::from_clients(
                "conflict-probe",
                normal,
                conditional,
                case.etag_version_tokens,
            );
            let write = timeout(
                Duration::from_secs(5),
                backend.put(
                    "head.json",
                    Bytes::from_static(b"candidate"),
                    WritePrecondition::MatchesVersion(case.token.to_string()),
                ),
            )
            .await
            .expect("conditional PUT probe timed out");
            server.abort();
            let sent = requests.lock().unwrap().clone();
            assert!(
                matches!(
                    &write,
                    Ok(WriteResult::PreconditionFailed { current_version })
                        if current_version == case.current_version
                ),
                "a 409 on If-Match {} must be a typed loser with the HEAD version: {write:?} after {sent:?}",
                case.if_match
            );
            assert_eq!(
                sent,
                [
                    format!("PUT If-Match {}", case.if_match),
                    "HEAD".to_string()
                ],
                "the conflicting PUT is sent once, then the version is read back"
            );
        }
    }

    #[tokio::test]
    async fn safe_get_retries_but_ambiguous_conditional_put_is_attempted_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let counts = Arc::new(RequestCounts::default());
        let server = tokio::spawn(serve_retry_probe(listener, counts.clone()));

        let test_builder = || {
            configured_s3_builder("retry-probe")
                .with_endpoint(&endpoint)
                .with_allow_http(true)
                .with_access_key_id("test-access-key")
                .with_secret_access_key("test-secret-key")
                .with_region("us-east-1")
        };
        let (normal, conditional) =
            build_s3_clients(test_builder(), test_builder(), "retry-probe").unwrap();
        let normal_store: Arc<DynObjectStore> = normal;
        let conditional_write_store: Arc<DynObjectStore> = conditional;
        let backend = ObjectStoreBackend::new_with_conditional_write_store(
            normal_store,
            conditional_write_store,
            None,
        );

        let bytes = timeout(Duration::from_secs(5), backend.get("retry.txt"))
            .await
            .expect("GET retry probe timed out")
            .expect("default S3 client must retry one 503");
        assert_eq!(bytes, Bytes::from_static(b"visible"));
        assert_eq!(counts.gets.load(Ordering::SeqCst), 2);

        let write = timeout(
            Duration::from_secs(5),
            backend.put(
                "authority/head.json",
                Bytes::from_static(b"candidate"),
                WritePrecondition::DoesNotExist,
            ),
        )
        .await
        .expect("conditional PUT probe timed out");
        assert!(
            write.is_err(),
            "lost conditional response must stay ambiguous"
        );
        assert_eq!(counts.puts.load(Ordering::SeqCst), 1);

        server.abort();
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum IfMatchReply {
        AppliedThenUnavailable,
        UnappliedThenDisconnect,
        PreconditionFailed,
    }

    async fn serve_if_match(
        listener: TcpListener,
        reply: IfMatchReply,
        requests: Arc<Mutex<Vec<String>>>,
    ) {
        let (mut body, mut version) = ("before".to_owned(), "v1");
        while let Ok((mut socket, _)) = listener.accept().await {
            let request = read_request(&mut socket).await.unwrap();
            let (headers, payload) = request.split_once("\r\n\r\n").unwrap();
            let line = headers.lines().next().unwrap();
            requests.lock().unwrap().push(line.to_owned());
            let response = match line {
                "GET /cas-probe/head.json HTTP/1.1" | "HEAD /cas-probe/head.json HTTP/1.1" => {
                    let payload = if line.starts_with("GET ") { &body } else { "" };
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"{version}\"\r\n\
                         x-amz-version-id: provider-{version}\r\n\
                         Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\
                         Connection: close\r\n\r\n{payload}",
                        body.len(),
                    )
                }
                "PUT /cas-probe/head.json HTTP/1.1" => {
                    assert!(
                        headers
                            .lines()
                            .any(|h| h.eq_ignore_ascii_case("if-match: \"v1\""))
                    );
                    assert_eq!(payload, "after");
                    let status = match reply {
                        IfMatchReply::AppliedThenUnavailable if version == "v1" => {
                            body = payload.to_owned();
                            version = "v2";
                            "503 Service Unavailable"
                        }
                        IfMatchReply::UnappliedThenDisconnect => continue,
                        _ => "412 Precondition Failed",
                    };
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                }
                _ => panic!("unexpected request: {line}"),
            };
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn if_match_ambiguous_responses_are_attempted_once() {
        use arco_storage_object_store::exact_provider_version;
        use object_store::{ClientOptions, aws::S3ConditionalPut};

        for (region, etag_only) in [("us-east-1", false), ("auto", true)] {
            for reply in [
                IfMatchReply::AppliedThenUnavailable,
                IfMatchReply::UnappliedThenDisconnect,
                IfMatchReply::PreconditionFailed,
            ] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let endpoint = format!("http://{}", listener.local_addr().unwrap());
                let requests = Arc::new(Mutex::new(Vec::new()));
                let server = tokio::spawn(serve_if_match(listener, reply, requests.clone()));
                let builder = AmazonS3Builder::new()
                    .with_bucket_name("cas-probe")
                    .with_endpoint(&endpoint)
                    .with_access_key_id("test-access-key")
                    .with_secret_access_key("test-secret-key")
                    .with_region(region)
                    .with_conditional_put(S3ConditionalPut::ETagMatch)
                    .with_client_options(
                        ClientOptions::new()
                            .with_allow_http(true)
                            .with_proxy_url(&endpoint)
                            .with_proxy_excludes("127.0.0.1"),
                    );
                let (normal, conditional) =
                    build_s3_clients(builder.clone(), builder, "cas-probe").unwrap();
                // Loopback uses the same version-token mode as each provider profile.
                let backend =
                    S3StorageBackend::from_clients("cas-probe", normal, conditional, etag_only);
                let exercise = async {
                    let (before, meta) = backend
                        .get_bounded_with_meta("head.json", 16)
                        .await
                        .unwrap();
                    assert_eq!(before, "before");
                    assert_eq!(
                        exact_provider_version(&meta.version).as_deref(),
                        (!etag_only).then_some("provider-v1")
                    );
                    let write = backend
                        .put(
                            "head.json",
                            Bytes::from_static(b"after"),
                            WritePrecondition::MatchesVersion(meta.version.clone()),
                        )
                        .await;
                    if reply == IfMatchReply::PreconditionFailed {
                        let WriteResult::PreconditionFailed { current_version } = write.unwrap()
                        else {
                            panic!("{region} {reply:?}: expected a definite precondition failure");
                        };
                        assert_eq!(current_version, meta.version);
                    } else {
                        assert!(
                            matches!(write, Err(arco_core::Error::Storage { .. })),
                            "{region} {reply:?}: {write:?}"
                        );
                    }
                    let (after, updated) = backend
                        .get_bounded_with_meta("head.json", 16)
                        .await
                        .unwrap();
                    if reply == IfMatchReply::AppliedThenUnavailable {
                        assert_eq!(after, "after");
                        assert_ne!(updated.version, meta.version);
                    } else {
                        assert_eq!(after, before);
                        assert_eq!(updated.version, meta.version);
                    }
                };
                timeout(Duration::from_secs(5), exercise)
                    .await
                    .expect("loopback If-Match scenario timed out");
                server.abort();
                let mut expected = vec![
                    "GET /cas-probe/head.json HTTP/1.1",
                    "PUT /cas-probe/head.json HTTP/1.1",
                ];
                if reply == IfMatchReply::PreconditionFailed {
                    expected.push("HEAD /cas-probe/head.json HTTP/1.1");
                }
                expected.push("GET /cas-probe/head.json HTTP/1.1");
                assert_eq!(*requests.lock().unwrap(), expected, "{region} {reply:?}");
            }
        }
    }

    #[tokio::test]
    async fn list_response_namespace_flood_is_rejected() {
        let contents = [list_contents("ledger/flood.json", "&quot;flood&quot;", 1)];
        let (control, _) = list_loopback_page(list_objects_v2_page("", &contents)).await;
        assert_eq!(
            control
                .expect("the page without the flood must parse")
                .len(),
            1
        );

        // A hostile or compromised endpoint can declare any number of
        // namespaces on one start tag; quick-xml 0.42 caps them at 128 and reports
        // `TooManyBindings` (0.41 capped at 256 as `TooManyDeclarations`).
        let mut flood = String::new();
        for index in 0..300 {
            write!(flood, " xmlns:p{index}=\"urn:arco:flood:{index}\"").unwrap();
        }
        let (listed, served) = list_loopback_page(list_objects_v2_page(&flood, &contents)).await;
        let error =
            listed.expect_err("300 namespace declarations on one start tag must be rejected");
        assert!(
            format!("{error:?}").contains("TooManyBindings"),
            "list failed for another reason: {error:?}"
        );
        assert_eq!(served, 1, "a rejected list response must not be retried");
    }

    #[tokio::test]
    async fn list_response_keys_and_entities_survive_quick_xml_upgrade() {
        let page = list_objects_v2_page(
            "",
            &[
                list_contents(
                    "ledger/a&amp;b &lt;c&gt; &apos;d&apos;.json",
                    "&quot;0123456789abcdef0123456789abcdef&quot;",
                    42,
                ),
                list_contents(
                    "ledger/caf&#233;/r&#xE9;sum&#xe9;.json",
                    "\"fedcba9876543210fedcba9876543210-2\"",
                    0,
                ),
            ],
        );
        let (listed, served) = list_loopback_page(page).await;
        let objects = listed.expect("a benign list page must parse");
        assert_eq!(served, 1);
        assert_eq!(
            listed_identity(&objects),
            [
                (
                    "ledger/a&b <c> 'd'.json",
                    42,
                    Some("\"0123456789abcdef0123456789abcdef\"")
                ),
                (
                    "ledger/caf\u{e9}/r\u{e9}sum\u{e9}.json",
                    0,
                    Some("\"fedcba9876543210fedcba9876543210-2\"")
                ),
            ]
        );
        for meta in &objects {
            assert_eq!(
                meta.last_modified.map(|at| at.to_rfc3339()).as_deref(),
                Some("2026-11-29T12:00:00+00:00")
            );
        }
    }

    #[tokio::test]
    async fn list_response_preserves_whitespace_around_keys_and_etags() {
        // quick-xml 0.37 trimmed element text, so a key with surrounding
        // spaces was listed under a path that does not exist. quick-xml 0.38
        // and later keep keys and ETags exactly as the provider sent them.
        let page = list_objects_v2_page(
            "",
            &[list_contents(
                " padded/key.json ",
                " &quot;padded-etag&quot; ",
                7,
            )],
        );
        let (listed, served) = list_loopback_page(page).await;
        let objects = listed.expect("a page with padded keys must parse");
        assert_eq!(served, 1);
        assert_eq!(
            listed_identity(&objects),
            [(" padded/key.json ", 7, Some(" \"padded-etag\" "))]
        );
    }

    #[tokio::test]
    async fn list_response_rejects_keys_with_line_breaks() {
        // object_store rejects control characters in listed paths, so a key
        // with a line break fails the listing on every quick-xml version. The
        // LF that quick-xml 0.38 and later make of a literal CR therefore
        // cannot list a key under a renamed path.
        for key in [
            "eol/cr\rkey.json",
            "eol/crlf\r\nkey.json",
            "eol/ref&#13;key.json",
        ] {
            let page = list_objects_v2_page("", &[list_contents(key, "&quot;eol&quot;", 1)]);
            let (listed, served) = list_loopback_page(page).await;
            let error = listed.expect_err("a listed key with a line break must be rejected");
            assert!(
                format!("{error:?}").contains("illegal character sequence"),
                "listing {key:?} failed for another reason: {error:?}"
            );
            assert_eq!(served, 1, "a rejected list response must not be retried");
        }
    }

    #[tokio::test]
    async fn list_response_normalizes_literal_line_breaks_in_etags() {
        // From quick-xml 0.38, literal CR and CRLF in element text become LF,
        // as XML 1.0 requires, while a `&#13;` character reference is kept.
        // quick-xml 0.37 kept the literal line breaks.
        let page = list_objects_v2_page(
            "",
            &[list_contents(
                "eol/etag.json",
                "&quot;cr\rcrlf\r\nref&#13;&quot;",
                3,
            )],
        );
        let (listed, served) = list_loopback_page(page).await;
        let objects = listed.expect("a page with line breaks in an ETag must parse");
        assert_eq!(served, 1);
        assert_eq!(
            listed_identity(&objects),
            [("eol/etag.json", 3, Some("\"cr\ncrlf\nref\r\""))]
        );
    }
}
