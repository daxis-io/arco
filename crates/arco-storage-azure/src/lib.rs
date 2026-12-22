//! Azure Blob Storage adapter for Arco storage contracts.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_core::storage::{
    AzureAuthority, ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{Error, Result};
use arco_storage_object_store::{ObjectStoreBackend, no_automatic_request_retries};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::DynObjectStore;
use object_store::azure::{AzureConfigKey, MicrosoftAzure, MicrosoftAzureBuilder};
use object_store::signer::Signer as ObjectStoreSigner;

/// Azure Blob Storage implementation of the Arco storage contract.
#[derive(Debug, Clone)]
pub struct AzureStorageBackend {
    inner: ObjectStoreBackend,
    account: Option<String>,
    container: String,
}

impl AzureStorageBackend {
    /// Creates an Azure Blob Storage adapter from a container name or
    /// `az://`/`azure://` container reference.
    ///
    /// Bounded ordered listing remains disabled because Azure account layout
    /// cannot be inferred safely at construction.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty container or invalid Azure configuration.
    pub fn new(container: &str) -> Result<Self> {
        let container = normalize_container(container)?;
        let builder = configured_azure_builder(&container);
        let account = public_cloud_account(&builder);
        let (azure, conditional_azure) = build_azure_clients(builder.clone(), builder, &container)?;
        Ok(Self::from_clients(
            azure,
            conditional_azure,
            account,
            container,
        ))
    }

    /// Wires the adapter over a retrying client and a single-attempt
    /// conditional-write client.
    ///
    /// Azure answers a lost `If-Match` race with 412. A 409 on a write means
    /// that the blob or container refuses writes, for example under a lease,
    /// an immutability policy or a pending copy, so the adapter keeps it a
    /// storage error with the provider's error code.
    fn from_clients(
        azure: Arc<MicrosoftAzure>,
        conditional_azure: Arc<MicrosoftAzure>,
        account: Option<String>,
        container: String,
    ) -> Self {
        let store: Arc<DynObjectStore> = azure.clone();
        let conditional_write_store: Arc<DynObjectStore> = conditional_azure;
        let signer: Arc<dyn ObjectStoreSigner> = azure;
        Self {
            inner: ObjectStoreBackend::new_with_conditional_write_store(
                store,
                conditional_write_store,
                Some(signer),
            ),
            account,
            container,
        }
    }
}

fn configured_azure_builder(container: &str) -> MicrosoftAzureBuilder {
    MicrosoftAzureBuilder::from_env().with_container_name(container)
}

/// The account whose public-cloud endpoint the builder resolves to. An endpoint
/// override can point the same account name at other storage, so it has none.
fn public_cloud_account(builder: &MicrosoftAzureBuilder) -> Option<String> {
    let overridden = builder
        .get_config_value(&AzureConfigKey::Endpoint)
        .is_some()
        || [
            AzureConfigKey::UseEmulator,
            AzureConfigKey::UseFabricEndpoint,
        ]
        .iter()
        .any(|key| builder.get_config_value(key).as_deref() != Some("false"));
    if overridden {
        return None;
    }
    builder.get_config_value(&AzureConfigKey::AccountName)
}

fn build_azure_clients(
    normal_builder: MicrosoftAzureBuilder,
    conditional_builder: MicrosoftAzureBuilder,
    container: &str,
) -> Result<(Arc<MicrosoftAzure>, Arc<MicrosoftAzure>)> {
    let normal = Arc::new(normal_builder.build().map_err(|error| {
        Error::storage_with_source(
            format!("failed to configure Azure container '{container}'"),
            error,
        )
    })?);
    let conditional = Arc::new(
        conditional_builder
            .with_retry(no_automatic_request_retries())
            .build()
            .map_err(|error| {
                Error::storage_with_source(
                    format!("failed to configure conditional Azure container '{container}'"),
                    error,
                )
            })?,
    );
    Ok((normal, conditional))
}

fn normalize_container(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("az://")
        .or_else(|| trimmed.strip_prefix("azure://"))
        .unwrap_or(trimmed);
    let container = without_scheme
        .split_once('/')
        .map_or(without_scheme, |(container, _)| container)
        .trim();
    if container.is_empty() {
        return Err(Error::InvalidInput(
            "Azure container name cannot be empty".to_string(),
        ));
    }
    Ok(container.to_string())
}

#[async_trait]
impl StorageBackend for AzureStorageBackend {
    fn azure_authority(&self) -> Option<AzureAuthority<'_>> {
        Some(AzureAuthority {
            account: self.account.as_deref(),
            container: &self.container,
        })
    }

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
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arco_core::storage::{StorageBackend, WritePrecondition};
    use bytes::Bytes;
    use object_store::azure::MicrosoftAzureBuilder;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::{
        AzureStorageBackend, build_azure_clients, normalize_container, public_cloud_account,
    };

    /// The blob's `ETag`, unchanged by the refused write.
    const ETAG: &str = "\"0x8D000000000001\"";

    fn assert_storage_backend<T: StorageBackend>() {}

    /// Renders an error and every source below it.
    fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
        std::iter::successors(Some(error), |error| error.source())
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" <- ")
    }

    /// Reads one request: its headers and a `Content-Length` body.
    async fn read_request(socket: &mut TcpStream) -> String {
        let mut buffer = Vec::new();
        while let Ok(read) = socket.read_buf(&mut buffer).await {
            if read == 0 {
                break;
            }
            if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                let length = String::from_utf8_lossy(&buffer[..end])
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if buffer.len() >= end + 4 + length {
                    break;
                }
            }
        }
        String::from_utf8_lossy(&buffer).into_owned()
    }

    /// Answers every PUT with a 409 carrying Azure's error `code`, as Azure
    /// does when the blob refuses writes, and every HEAD with the unchanged
    /// blob, recording each request's method and `If-Match` value.
    async fn serve_blob_conflict(
        listener: TcpListener,
        code: &'static str,
        requests: Arc<Mutex<Vec<String>>>,
    ) {
        while let Ok((mut socket, _)) = listener.accept().await {
            let request = read_request(&mut socket).await;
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
                "PUT" => {
                    let body = format!(
                        "<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>{code}</Code><Message>The blob refuses writes.</Message></Error>"
                    );
                    format!(
                        "HTTP/1.1 409 Conflict\r\nContent-Type: application/xml\r\nx-ms-error-code: {code}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                }
                "HEAD" => format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 9\r\nETag: {ETAG}\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n"
                ),
                _ => "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string(),
            };
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    }

    #[tokio::test]
    async fn blob_state_conflicts_on_if_match_puts_stay_storage_errors() {
        for code in ["LeaseIdMissing", "BlobImmutableDueToPolicy"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let server = tokio::spawn(serve_blob_conflict(listener, code, requests.clone()));
            let builder = || {
                MicrosoftAzureBuilder::new()
                    .with_account("conflictprobe")
                    .with_container_name("authority")
                    .with_endpoint(endpoint.clone())
                    .with_allow_http(true)
                    .with_skip_signature(true)
            };
            let (azure, conditional_azure) =
                build_azure_clients(builder(), builder(), "authority").unwrap();
            let backend = AzureStorageBackend::from_clients(
                azure,
                conditional_azure,
                None,
                "authority".to_string(),
            );
            let write = timeout(
                Duration::from_secs(5),
                backend.put(
                    "head.json",
                    Bytes::from_static(b"candidate"),
                    WritePrecondition::MatchesVersion(
                        r#"{"e_tag":"\"0x8D000000000001\"","version":null}"#.to_string(),
                    ),
                ),
            )
            .await
            .expect("conditional PUT probe timed out");
            server.abort();
            let sent = requests.lock().unwrap().clone();
            let cause = match &write {
                Err(error) => error_chain(error),
                Ok(result) => panic!(
                    "a 409 {code} means the blob refuses writes, not a lost race; it must stay \
                     a storage error: {result:?} after {sent:?}"
                ),
            };
            assert!(
                cause.contains("409") && cause.contains(code),
                "the storage error must keep the provider's cause: {cause}"
            );
            assert_eq!(
                sent,
                [format!("PUT If-Match {ETAG}")],
                "the refused PUT is sent once and nothing is read back"
            );
        }
    }

    #[test]
    fn azure_backend_implements_storage_contract() {
        assert_storage_backend::<AzureStorageBackend>();
    }

    #[test]
    fn an_account_is_reported_only_for_its_public_cloud_endpoint() {
        let builder = || MicrosoftAzureBuilder::new().with_account("arcoacct");
        assert_eq!(
            public_cloud_account(&builder()).as_deref(),
            Some("arcoacct")
        );
        assert_eq!(public_cloud_account(&MicrosoftAzureBuilder::new()), None);
        for overridden in [
            builder().with_endpoint("https://proxy.example".to_string()),
            builder().with_use_emulator(true),
            builder().with_use_fabric_endpoint(true),
        ] {
            assert_eq!(public_cloud_account(&overridden), None);
        }
    }

    #[test]
    fn normalizes_azure_container_references() {
        assert_eq!(
            normalize_container("az://authority/path").unwrap(),
            "authority"
        );
        assert_eq!(
            normalize_container("azure://authority").unwrap(),
            "authority"
        );
        assert_eq!(normalize_container("authority").unwrap(), "authority");
        assert!(normalize_container("  ").is_err());
    }
}
