//! Starts one operator-configured Flow worker-pull workspace in the API.

use std::io::Read;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arco_catalog::managed_delta_snapshot::{R2DeletionBoundaryAttestation, R2ReaderHoldProfile};
use arco_core::managed_delta_snapshot::SnapshotWorkspaceScope;
use arco_core::storage::{ClassifiedBytes, ListPage, ObjectMeta, StorageBackend};
use arco_core::{Error, Result, ScopedStorage, WritePrecondition, WriteResult};
use arco_flow::orchestration::events::TaskDef;
use arco_flow::orchestration::worker_pull::{WorkerPull, WorkerPullConfig};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::config::Config;
use crate::error::{ApiError, ApiResult};

const MAX_CONFIG_BYTES: u64 = 64 * 1024;
pub const MOUNT: &str = "/worker-pull";

pub mod native_delta;
pub mod snapshot;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PilotFile {
    tenant: String,
    workspace: String,
    storage_prefix: Option<String>,
    host: WorkerPullConfig,
    native_delta_table_id: Option<Uuid>,
    snapshot_workspace: Option<SnapshotWorkspaceScope>,
    snapshot_retention_r2: Option<SnapshotRetentionR2>,
    // Opt-in draft: keyed acceptances bind a pending immediate wake. Off by default.
    #[serde(default)]
    durable_wake_draft: bool,
    // Set only after every reader and writer supports wake acknowledgements. Off by default.
    #[serde(default)]
    durable_wake_delivery_ready: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SnapshotRetentionR2 {
    account_id: String,
    bucket: String,
    tenant: String,
    workspace: String,
    snapshot_workspace: SnapshotWorkspaceScope,
    deletion_boundary_attestation: R2DeletionBoundaryAttestation,
}

pub struct WorkerPullPilot {
    tenant: String,
    workspace: String,
    pub(crate) host: WorkerPull,
    pub(crate) native_delta_table_id: Option<Uuid>,
    pub(crate) snapshot_workspace: Option<SnapshotWorkspaceScope>,
    pub(crate) snapshot_retention_r2: Option<Arc<R2ReaderHoldProfile>>,
}

impl WorkerPullPilot {
    pub(crate) fn load(
        path: &Path,
        backend: Arc<dyn StorageBackend>,
        config: &Config,
    ) -> Result<(Arc<dyn StorageBackend>, Self)> {
        let invalid = || Error::InvalidInput("invalid worker-pull pilot configuration".into());
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(MAX_CONFIG_BYTES + 1).read_to_end(&mut bytes))
            .map_err(|_| {
                Error::InvalidInput("cannot read worker-pull pilot configuration".into())
            })?;
        if bytes.len() as u64 > MAX_CONFIG_BYTES {
            return Err(invalid());
        }
        let PilotFile {
            tenant,
            workspace,
            storage_prefix,
            host,
            native_delta_table_id,
            snapshot_workspace,
            snapshot_retention_r2,
            durable_wake_draft,
            durable_wake_delivery_ready,
        } = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        let callback: axum::http::Uri = host
            .callback_base_url
            .expose_str()
            .parse()
            .map_err(|_| invalid())?;
        if !valid_segment(&tenant)
            || !valid_segment(&workspace)
            || snapshot_workspace
                .as_ref()
                .is_some_and(|scope| !scope.is_valid())
            || callback.path() != MOUNT
            || (durable_wake_delivery_ready && !durable_wake_draft)
            || callback
                .authority()
                .is_none_or(|authority| authority.as_str().contains('@'))
        {
            return Err(invalid());
        }
        if snapshot_retention_r2.is_some() && storage_prefix.is_some() {
            return Err(invalid_snapshot_retention());
        }
        let backend: Arc<dyn StorageBackend> = match storage_prefix {
            Some(prefix) => Arc::new(PrefixedStorage::new(backend, &prefix)?),
            None => backend,
        };
        let storage = ScopedStorage::new(Arc::clone(&backend), &tenant, &workspace)?;
        let snapshot_retention_r2 = snapshot_retention_r2
            .map(|profile| profile.approve(config, &storage, snapshot_workspace.as_ref()))
            .transpose()?
            .map(Arc::new);
        let mut host = WorkerPull::new(storage, host)
            .map_err(|_| invalid())?
            .with_selected_terminal_replay();
        if durable_wake_draft {
            // The draft's acceptances take the pointer claim like every other pilot transaction.
            host = host.with_durable_wake_draft().with_pointer_takeover_fence();
        }
        if durable_wake_delivery_ready {
            host = host.with_wake_delivery_ready();
        }
        if let Some(scope) = &snapshot_workspace {
            let profile = snapshot_retention_r2.clone();
            host =
                host.with_snapshot_hold_check(scope.clone(), move |storage, plan, input, now| {
                    snapshot::check_hold(storage, plan, input, now, profile.clone())
                });
        }
        if let Some(table_id) = native_delta_table_id {
            host = host.with_native_delta_table(table_id.to_string());
        }
        Ok((
            backend,
            Self {
                tenant,
                workspace,
                host,
                native_delta_table_id,
                snapshot_workspace,
                snapshot_retention_r2,
            },
        ))
    }

    pub(crate) fn matches(&self, tenant: &str, workspace: &str) -> bool {
        self.tenant == tenant && self.workspace == workspace
    }
}

fn invalid_snapshot_retention() -> Error {
    Error::InvalidInput("invalid R2 snapshot reader retention profile".into())
}

impl SnapshotRetentionR2 {
    fn approve(
        self,
        config: &Config,
        storage: &ScopedStorage,
        mapping: Option<&SnapshotWorkspaceScope>,
    ) -> Result<R2ReaderHoldProfile> {
        let root = format!("s3://{}", self.bucket);
        let endpoint = format!("https://{}.r2.cloudflarestorage.com", self.account_id);
        if self.account_id.len() != 32
            || !self
                .account_id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !(3..=63).contains(&self.bucket.len())
            || self.bucket.starts_with('-')
            || self.bucket.ends_with('-')
            || !self
                .bucket
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase() || b == b'-')
            || config.storage.bucket.as_deref() != Some(root.as_str())
            || config.storage.managed_delta_root.is_some()
            || self.tenant != storage.tenant_id()
            || storage.scope().workspace_id() != Some(self.workspace.as_str())
            || mapping != Some(&self.snapshot_workspace)
            || !arco_storage::matches_r2_authority(
                storage.backend().as_ref(),
                &endpoint,
                &self.bucket,
            )
        {
            return Err(invalid_snapshot_retention());
        }
        R2ReaderHoldProfile::from_operator_attestation(
            storage.backend().clone(),
            &endpoint,
            &self.bucket,
            &self.tenant,
            &self.workspace,
            &self.deletion_boundary_attestation,
        )
        .map_err(|_| invalid_snapshot_retention())
    }
}

fn valid_segment(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

pub fn validate_api_config(config: &Config) -> Result<()> {
    let bucket = config
        .storage
        .bucket
        .as_deref()
        .filter(|_| !config.debug)
        .ok_or_else(|| {
            Error::InvalidInput(
                "worker-pull pilot requires JWT authentication and durable storage".into(),
            )
        })?
        .trim();
    if bucket
        .strip_prefix("s3://")
        .or_else(|| bucket.strip_prefix("s3a://"))
        .is_some_and(|bucket| bucket.trim_end_matches('/').contains('/'))
    {
        return Err(Error::InvalidInput(
            "worker-pull storage bucket must omit its path; use storagePrefix in the pilot file"
                .into(),
        ));
    }
    Ok(())
}

/// Checks pointer presence before a fresh worker-pull submission stages effects.
///
/// A claim-taking host accepts a claimed pointer, because its transactions take the claim.
pub async fn require_submission_pointer(storage: &ScopedStorage, claims: bool) -> ApiResult<()> {
    let checked = if claims {
        arco_flow::orchestration::state::require_claim_aware_workspace_pointer(storage).await
    } else {
        arco_flow::orchestration::state::require_workspace_pointer(storage).await
    };
    match checked {
        Ok(()) => Ok(()),
        Err(error) => Err(crate::routes::orchestration::pilot_acceptance_error(
            &error.into(),
        )),
    }
}

pub fn require_legacy_flow_writes(config: &Config) -> ApiResult<()> {
    if config.worker_pull_pilot_path.is_some() {
        return Err(ApiError::conflict(
            "legacy orchestration writes are disabled for the worker-pull pilot",
        ));
    }
    Ok(())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionLimits {
    max_attempts: Option<u32>,
    heartbeat_timeout_sec: Option<u32>,
}

impl ExecutionLimits {
    pub(crate) fn parse(execution: &Value) -> ApiResult<Self> {
        if execution.is_null() {
            return Ok(Self::default());
        }
        let limits = Self::deserialize(execution).map_err(|_| {
            ApiError::bad_request("asset execution must declare valid worker-pull limits")
        })?;
        if limits.max_attempts == Some(0) || limits.heartbeat_timeout_sec == Some(0) {
            return Err(ApiError::bad_request(
                "worker-pull execution limits must be positive",
            ));
        }
        Ok(limits)
    }

    pub(crate) fn apply(self, task: &mut TaskDef) {
        if let Some(max_attempts) = self.max_attempts {
            task.max_attempts = max_attempts;
        }
        if let Some(timeout) = self.heartbeat_timeout_sec {
            task.heartbeat_timeout_sec = timeout;
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeltaOutput {
    format: String,
    table_id: Uuid,
}

const MISSING_OUTPUT_OPT_OUT: &str =
    "worker-pull pilot assets without a native Delta output must declare publishesOutput: false";
const CONFLICTING_OUTPUT: &str =
    "publishesOutput=false conflicts with a native publication destination";

fn parse_native_output(io: &Value) -> ApiResult<DeltaOutput> {
    DeltaOutput::deserialize(io)
        .map_err(|_| ApiError::bad_request("native Delta output requires format and tableId"))
}

pub fn is_native_destination(io: &Value) -> ApiResult<bool> {
    if io.get("format").and_then(Value::as_str) != Some("delta") || io.get("tableId").is_none() {
        return Ok(false);
    }
    Ok(parse_native_output(io)?.format == "delta")
}

pub fn validate_pilot_output(
    io: &Value,
    configured: Option<Uuid>,
    requires_visible_output: bool,
) -> ApiResult<Option<Uuid>> {
    let output = native_output(io, configured)?;
    match (output.is_some(), requires_visible_output) {
        (true, false) => Err(ApiError::bad_request(CONFLICTING_OUTPUT)),
        (false, true) => Err(ApiError::bad_request(MISSING_OUTPUT_OPT_OUT)),
        _ => Ok(output),
    }
}

pub fn native_output(io: &Value, configured: Option<Uuid>) -> ApiResult<Option<Uuid>> {
    if io.is_null() || io.as_object().is_some_and(serde_json::Map::is_empty) {
        return Ok(None);
    }
    let Some(configured) = configured else {
        return Err(ApiError::bad_request(
            "worker-pull pilot assets must omit native I/O declarations",
        ));
    };
    let output = parse_native_output(io)?;
    if output.format != "delta" || output.table_id != configured {
        return Err(ApiError::bad_request(
            "native Delta output must match the configured table",
        ));
    }
    Ok(Some(configured))
}

// Translate object keys while preserving the provider's original conditional-write tokens.
struct PrefixedStorage {
    backend: Arc<dyn StorageBackend>,
    prefix: String,
}

impl PrefixedStorage {
    fn new(backend: Arc<dyn StorageBackend>, prefix: &str) -> Result<Self> {
        if prefix.len() > 512 || !prefix.split('/').all(valid_segment) {
            return Err(Error::InvalidInput(
                "invalid worker-pull storage prefix".into(),
            ));
        }
        Ok(Self {
            backend,
            prefix: format!("{prefix}/"),
        })
    }

    fn physical(&self, path: &str) -> Result<String> {
        ScopedStorage::validate_path(path)?;
        Ok(format!("{}{path}", self.prefix))
    }

    fn logical(&self, path: &str) -> Result<String> {
        path.strip_prefix(&self.prefix)
            .map(str::to_owned)
            .ok_or_else(|| Error::storage("storage returned a key outside the pilot prefix"))
    }

    fn logical_meta(&self, mut meta: ObjectMeta) -> Result<ObjectMeta> {
        meta.path = self.logical(&meta.path)?;
        Ok(meta)
    }
}

#[async_trait::async_trait]
impl StorageBackend for PrefixedStorage {
    fn is_r2(&self) -> bool {
        self.backend.is_r2()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        let (bytes, meta) = self
            .backend
            .get_bounded_with_meta(&self.physical(path)?, max_bytes)
            .await?;
        Ok((bytes, self.logical_meta(meta)?))
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        self.backend.get(&self.physical(path)?).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.backend.get_range(&self.physical(path)?, range).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> Result<ClassifiedBytes> {
        self.backend
            .get_range_with_ownership(&self.physical(path)?, range)
            .await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.backend
            .put(&self.physical(path)?, data, condition)
            .await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.backend.delete(&self.physical(path)?).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.backend
            .list(&self.physical(prefix)?)
            .await?
            .into_iter()
            .map(|meta| self.logical_meta(meta))
            .collect()
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ListPage> {
        let cursor = start_after
            .map(|cursor| self.physical(cursor))
            .transpose()?;
        let page = self
            .backend
            .list_page(&self.physical(prefix)?, cursor.as_deref(), limit)
            .await?;
        Ok(ListPage {
            objects: page
                .objects
                .into_iter()
                .map(|meta| self.logical_meta(meta))
                .collect::<Result<_>>()?,
            next_start_after: page
                .next_start_after
                .as_deref()
                .map(|cursor| self.logical(cursor))
                .transpose()?,
        })
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.backend
            .head(&self.physical(path)?)
            .await?
            .map(|meta| self.logical_meta(meta))
            .transpose()
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.backend.signed_url(&self.physical(path)?, expiry).await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use arco_core::storage::MemoryBackend;

    #[test]
    fn pilot_config_parse_errors_omit_invalid_credential_values() {
        let config = tempfile::NamedTempFile::new().unwrap();
        let sentinel = "malformed-pilot-signing-key-sentinel";
        std::fs::write(
            config.path(),
            serde_json::to_vec(&serde_json::json!({
                "tenant": "tenant",
                "workspace": "workspace",
                "host": {
                    "permits": 1,
                    "callbackBaseUrl": "https://worker.example/worker-pull",
                    "claimKey": sentinel,
                    "controlToken": "operator-control-token-sentinel-0000",
                    "sessions": {"left": "worker-session-token-sentinel-0000"}
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let error = WorkerPullPilot::load(
            config.path(),
            Arc::new(MemoryBackend::new()),
            &Config::default(),
        )
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains("invalid worker-pull pilot configuration"));
        assert!(
            !error.contains(sentinel),
            "pilot parse error leaked claim_key"
        );
    }

    #[test]
    fn pilot_wake_delivery_readiness_requires_the_wake_draft() {
        for (draft, valid) in [(false, false), (true, true)] {
            let config = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(
                config.path(),
                serde_json::to_vec(&serde_json::json!({
                    "tenant": "tenant",
                    "workspace": "workspace",
                    "durableWakeDraft": draft,
                    "durableWakeDeliveryReady": true,
                    "host": {
                        "permits": 1,
                        "callbackBaseUrl": "https://worker.example/worker-pull",
                        "claimKey": ([7_u8; 32]),
                        "controlToken": "operator-control-token-sentinel-0000",
                        "sessions": {"left": "worker-session-token-sentinel-0000"}
                    }
                }))
                .unwrap(),
            )
            .unwrap();
            let loaded = WorkerPullPilot::load(
                config.path(),
                Arc::new(MemoryBackend::new()),
                &Config::default(),
            );
            assert_eq!(loaded.is_ok(), valid);
        }
    }

    #[test]
    fn pilot_rejects_an_s3_bucket_path_instead_of_silently_using_the_bucket_root() {
        let mut config = Config::default();
        config.storage.bucket = Some("s3://pilot/ignored".into());
        assert!(validate_api_config(&config).is_err());
        config.storage.bucket = Some("s3://pilot".into());
        assert!(validate_api_config(&config).is_ok());
    }

    #[tokio::test]
    async fn prefix_storage_preserves_conditions_and_page_cursors() {
        let backing = Arc::new(MemoryBackend::new());
        let root = PrefixedStorage::new(backing.clone(), "conformance/s3/run").unwrap();
        let data = Bytes::from_static(b"test");
        for path in ["dir/a", "dir/b"] {
            root.put(path, data.clone(), WritePrecondition::DoesNotExist)
                .await
                .unwrap();
        }
        backing
            .put(
                "conformance/s3/run-other/dir/a",
                data.clone(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let head = root.head("dir/a").await.unwrap().unwrap();
        let native = backing
            .head("conformance/s3/run/dir/a")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.version, native.version);
        assert_eq!(head.etag, native.etag);
        assert_eq!(head.path, "dir/a");
        let (read, bound) = root
            .get_bounded_with_meta("dir/a", data.len())
            .await
            .unwrap();
        assert_eq!(read, data);
        assert_eq!(bound.path, head.path);
        assert_eq!(bound.version, head.version);
        assert!(
            root.get_bounded_with_meta("dir/a", data.len() - 1)
                .await
                .is_err()
        );
        assert!(matches!(
            root.put(
                "dir/a",
                data,
                WritePrecondition::MatchesVersion(head.version)
            )
            .await
            .unwrap(),
            WriteResult::Success { .. }
        ));

        let first = root.list_page("dir/", None, 1).await.unwrap();
        assert_eq!(first.objects[0].path, "dir/a");
        assert_eq!(first.next_start_after.as_deref(), Some("dir/a"));
        let second = root
            .list_page("dir/", first.next_start_after.as_deref(), 1)
            .await
            .unwrap();
        assert_eq!(second.objects[0].path, "dir/b");
        assert!(
            root.list_page("dir/", Some("../other/dir/a"), 1)
                .await
                .is_err()
        );
        assert_eq!(root.list("").await.unwrap().len(), 2);
    }
}
