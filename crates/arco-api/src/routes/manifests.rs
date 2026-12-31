//! Manifest management API routes for M1.
//!
//! Provides manifest upload and retrieval endpoints for asset deployment.
//!
//! ## Routes
//!
//! - `POST   /workspaces/{workspace_id}/manifests` - Deploy a new manifest
//! - `GET    /workspaces/{workspace_id}/manifests/{manifest_id}` - Get manifest by ID
//! - `GET    /workspaces/{workspace_id}/manifests` - List manifests

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, State};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use ulid::Ulid;
use utoipa::ToSchema;

use crate::context::RequestContext;
use crate::error::{ApiError, ApiErrorBody};
use crate::orchestration_compaction::{
    CompactionLease, OrchestrationCommitError, acquire_compaction_lease,
};
use crate::paths::{
    MANIFEST_IDEMPOTENCY_PREFIX, MANIFEST_LATEST_INDEX_PATH, MANIFEST_PREFIX,
    manifest_idempotency_path, manifest_path,
};
use crate::server::AppState;
use arco_core::{Error as CoreError, ScopedStorage, WritePrecondition, WriteResult};
use arco_flow::orchestration::compactor::{MicroCompactor, ScheduleDefinitionRow};
use arco_flow::orchestration::events::{OrchestrationEvent, OrchestrationEventData};

// ============================================================================
// Request/Response Types
// ============================================================================

/// Request to deploy a new manifest.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct DeployManifestRequest {
    /// Manifest version (e.g., "1.0").
    pub manifest_version: String,
    /// Code version identifier (e.g., git commit SHA).
    pub code_version_id: String,
    /// Git context for provenance.
    #[serde(default)]
    pub git: GitContext,
    /// Asset definitions.
    pub assets: Vec<AssetEntry>,
    /// Cron schedules (optional).
    #[serde(default)]
    pub schedules: Vec<ScheduleEntry>,
    /// Who deployed this manifest.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployed_by: Option<String>,
    /// Additional metadata.
    #[serde(default)]
    pub metadata: serde_json::Value,
}

/// Git context for deployment provenance.
#[derive(Debug, Default, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitContext {
    /// Repository URL.
    #[serde(default)]
    pub repository: String,
    /// Branch name.
    #[serde(default)]
    pub branch: String,
    /// Commit SHA.
    #[serde(default)]
    pub commit_sha: String,
    /// Commit message.
    #[serde(default)]
    pub commit_message: String,
    /// Author.
    #[serde(default)]
    pub author: String,
    /// Whether working directory was dirty.
    #[serde(default)]
    pub dirty: bool,
}

/// Asset entry in manifest.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetEntry {
    /// Asset key (namespace + name).
    pub key: AssetKey,
    /// Asset ID (UUID).
    pub id: String,
    /// Asset description.
    #[serde(default)]
    pub description: String,
    /// Asset owners.
    #[serde(default)]
    pub owners: Vec<String>,
    /// Asset tags.
    #[serde(default)]
    pub tags: serde_json::Value,
    /// Partitioning configuration.
    #[serde(default)]
    pub partitioning: serde_json::Value,
    /// Dependencies on other assets.
    #[serde(default)]
    pub dependencies: Vec<AssetDependency>,
    /// Code location.
    #[serde(default)]
    pub code: serde_json::Value,
    /// Data quality checks.
    #[serde(default)]
    pub checks: Vec<serde_json::Value>,
    /// Execution configuration.
    #[serde(default)]
    pub execution: serde_json::Value,
    /// Resource requirements.
    #[serde(default)]
    pub resources: serde_json::Value,
    /// I/O configuration.
    #[serde(default)]
    pub io: serde_json::Value,
    /// Whether an Arco-verified output is required. Applies only to manual runs and reruns; defaults to true.
    #[schema(default = true)]
    #[serde(default = "default_publishes_output", skip_serializing_if = "is_true")]
    pub publishes_output: bool,
    /// Transform fingerprint for change detection.
    #[serde(default)]
    pub transform_fingerprint: String,
}

fn default_publishes_output() -> bool {
    true
}

#[allow(clippy::trivially_copy_pass_by_ref)] // Serde passes a reference.
fn is_true(value: &bool) -> bool {
    *value
}

/// Asset key (namespace + name).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AssetKey {
    /// Namespace.
    pub namespace: String,
    /// Asset name.
    pub name: String,
}

/// Asset dependency.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetDependency {
    /// Upstream asset key.
    pub upstream_key: AssetKey,
    /// Parameter name in function signature.
    #[serde(default)]
    pub parameter_name: String,
    /// Partition mapping strategy.
    #[serde(default)]
    pub mapping: String,
}

/// Cron schedule entry.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleEntry {
    /// Schedule identifier.
    pub id: String,
    /// Cron expression.
    pub cron: String,
    /// Assets to trigger.
    pub assets: Vec<String>,
    /// Timezone.
    #[serde(default = "default_timezone")]
    pub timezone: String,
}

fn default_timezone() -> String {
    "UTC".to_string()
}

/// Response after deploying a manifest.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeployManifestResponse {
    /// Manifest ID (ULID).
    pub manifest_id: String,
    /// Workspace ID.
    pub workspace_id: String,
    /// Code version ID.
    pub code_version_id: String,
    /// Content fingerprint (SHA-256).
    pub fingerprint: String,
    /// Number of assets in manifest.
    pub asset_count: u32,
    /// Deployment timestamp.
    pub deployed_at: DateTime<Utc>,
}

/// Stored manifest metadata (what gets persisted).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StoredManifest {
    /// Manifest ID.
    pub manifest_id: String,
    /// Tenant ID.
    pub tenant_id: String,
    /// Workspace ID.
    pub workspace_id: String,
    /// Manifest version.
    pub manifest_version: String,
    /// Code version ID.
    pub code_version_id: String,
    /// Content fingerprint.
    pub fingerprint: String,
    /// Git context.
    pub git: GitContext,
    /// Asset entries.
    pub assets: Vec<AssetEntry>,
    /// Schedules.
    pub schedules: Vec<ScheduleEntry>,
    /// Deployment timestamp.
    pub deployed_at: DateTime<Utc>,
    /// Who deployed this.
    pub deployed_by: String,
    /// Additional metadata.
    pub metadata: serde_json::Value,
}

/// Manifest list item.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ManifestListItem {
    /// Manifest ID.
    pub manifest_id: String,
    /// Code version ID.
    pub code_version_id: String,
    /// Content fingerprint.
    pub fingerprint: String,
    /// Number of assets.
    pub asset_count: u32,
    /// Git branch (if available).
    pub git_branch: Option<String>,
    /// Git commit (if available).
    pub git_commit: Option<String>,
    /// Deployment timestamp.
    pub deployed_at: DateTime<Utc>,
    /// Who deployed this.
    pub deployed_by: String,
}

/// Response for listing manifests.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListManifestsResponse {
    /// List of manifests.
    pub manifests: Vec<ManifestListItem>,
}

type ScheduleDefinitions = std::collections::HashMap<String, ScheduleDefinitionRow>;

const MAX_MANIFEST_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LatestManifestIndex {
    latest_manifest_id: String,
    deployed_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManifestIdempotencyRecord {
    idempotency_key: String,
    manifest_id: String,
    workspace_id: String,
    code_version_id: String,
    fingerprint: String,
    asset_count: u32,
    deployed_at: DateTime<Utc>,
    #[serde(default)]
    starting_index: StartingIndex,
}

/// The latest-manifest index as read before a keyed deploy stored anything.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum StartingIndex {
    /// The record was written before this was recorded.
    #[default]
    Unknown,
    /// There was no index.
    Missing,
    /// While the index still has this version, no other deploy has replaced it.
    Version(String),
}

impl From<ManifestIdempotencyRecord> for DeployManifestResponse {
    fn from(record: ManifestIdempotencyRecord) -> Self {
        Self {
            manifest_id: record.manifest_id,
            workspace_id: record.workspace_id,
            code_version_id: record.code_version_id,
            fingerprint: record.fingerprint,
            asset_count: record.asset_count,
            deployed_at: record.deployed_at,
        }
    }
}

// ============================================================================
// Helpers
// ============================================================================

fn ensure_workspace(ctx: &RequestContext, workspace_id: &str) -> Result<(), ApiError> {
    if workspace_id != ctx.workspace {
        return Err(ApiError::not_found("workspace not found"));
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn validate_manifest(request: &DeployManifestRequest) -> Result<(), ApiError> {
    if request.manifest_version.trim().is_empty() {
        return Err(ApiError::bad_request("manifestVersion is required"));
    }
    if request.code_version_id.trim().is_empty() {
        return Err(ApiError::bad_request("codeVersionId is required"));
    }
    if request.assets.is_empty() {
        return Err(ApiError::bad_request(
            "manifest must contain at least one asset",
        ));
    }

    let mut asset_keys = HashSet::new();
    for asset in &request.assets {
        if asset.key.namespace.trim().is_empty() || asset.key.name.trim().is_empty() {
            return Err(ApiError::bad_request(
                "asset key must include namespace and name",
            ));
        }
        if asset.id.trim().is_empty() {
            return Err(ApiError::bad_request("asset id is required"));
        }
        if !asset.publishes_output && crate::worker_pull_pilot::is_native_destination(&asset.io)? {
            return Err(ApiError::bad_request(
                "publishesOutput=false conflicts with a native publication destination",
            ));
        }

        let canonical = arco_flow::orchestration::canonicalize_asset_key(&format!(
            "{}/{}",
            asset.key.namespace, asset.key.name
        ))
        .map_err(ApiError::bad_request)?;

        if !asset_keys.insert(canonical) {
            return Err(ApiError::bad_request("duplicate asset key in manifest"));
        }
    }

    for asset in &request.assets {
        let asset_key = arco_flow::orchestration::canonicalize_asset_key(&format!(
            "{}/{}",
            asset.key.namespace, asset.key.name
        ))
        .map_err(ApiError::bad_request)?;

        for dependency in &asset.dependencies {
            let upstream = arco_flow::orchestration::canonicalize_asset_key(&format!(
                "{}/{}",
                dependency.upstream_key.namespace, dependency.upstream_key.name
            ))
            .map_err(ApiError::bad_request)?;

            if !asset_keys.contains(&upstream) {
                return Err(ApiError::bad_request(format!(
                    "asset '{asset_key}' depends on unknown asset '{upstream}'",
                )));
            }
        }
    }

    let mut schedule_ids = HashSet::new();
    for schedule in &request.schedules {
        if schedule.id.trim().is_empty() {
            return Err(ApiError::bad_request("schedule id is required"));
        }
        if schedule.cron.trim().is_empty() {
            return Err(ApiError::bad_request("schedule cron is required"));
        }

        let field_count = schedule.cron.split_whitespace().count();
        if field_count != 5 && field_count != 6 {
            return Err(ApiError::bad_request(
                "schedule cron must have 5 fields (min..dow) or 6 fields (sec..dow)",
            ));
        }
        let normalized = if field_count == 5 {
            format!("0 {}", schedule.cron)
        } else {
            schedule.cron.clone()
        };
        if cron::Schedule::from_str(&normalized).is_err() {
            return Err(ApiError::bad_request("invalid schedule cron"));
        }

        if schedule.timezone.parse::<chrono_tz::Tz>().is_err() {
            return Err(ApiError::bad_request("invalid schedule timezone"));
        }
        if schedule.assets.is_empty() {
            return Err(ApiError::bad_request(
                "schedule must include at least one asset",
            ));
        }

        for asset in &schedule.assets {
            let canonical = arco_flow::orchestration::canonicalize_asset_key(asset)
                .map_err(ApiError::bad_request)?;

            if !asset_keys.contains(&canonical) {
                return Err(ApiError::bad_request(format!(
                    "schedule '{}' references unknown asset '{canonical}'",
                    schedule.id
                )));
            }
        }

        if !schedule_ids.insert(schedule.id.clone()) {
            return Err(ApiError::bad_request("duplicate schedule id in manifest"));
        }
    }

    Ok(())
}

fn compute_fingerprint(request: &DeployManifestRequest) -> Result<String, ApiError> {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct FingerprintPayload {
        manifest_version: String,
        code_version_id: String,
        git: GitContext,
        assets: Vec<AssetEntry>,
        schedules: Vec<ScheduleEntry>,
        metadata: serde_json::Value,
    }

    let mut assets = request.assets.clone();
    assets.sort_by(|a, b| {
        (&a.key.namespace, &a.key.name, &a.id).cmp(&(&b.key.namespace, &b.key.name, &b.id))
    });

    let mut schedules = request.schedules.clone();
    schedules
        .sort_by(|a, b| (a.id.as_str(), a.cron.as_str()).cmp(&(b.id.as_str(), b.cron.as_str())));

    let payload = FingerprintPayload {
        manifest_version: request.manifest_version.clone(),
        code_version_id: request.code_version_id.clone(),
        git: request.git.clone(),
        assets,
        schedules,
        metadata: request.metadata.clone(),
    };

    let json = serde_json::to_vec(&payload).map_err(|e| {
        ApiError::internal(format!("failed to serialize manifest for fingerprint: {e}"))
    })?;
    let hash = Sha256::digest(&json);
    Ok(hex::encode(hash))
}

async fn load_idempotency_record(
    storage: &ScopedStorage,
    idempotency_key: &str,
) -> Result<Option<ManifestIdempotencyRecord>, ApiError> {
    let path = manifest_idempotency_path(idempotency_key);
    match storage.get_raw(&path).await {
        Ok(bytes) => {
            let record: ManifestIdempotencyRecord =
                serde_json::from_slice(&bytes).map_err(|e| {
                    ApiError::internal(format!("failed to parse idempotency record: {e}"))
                })?;
            Ok(Some(record))
        }
        Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => Ok(None),
        Err(err) => Err(ApiError::internal(format!(
            "failed to read idempotency record: {err}"
        ))),
    }
}

fn ensure_same_manifest(
    record: &ManifestIdempotencyRecord,
    fingerprint: &str,
) -> Result<(), ApiError> {
    if record.fingerprint == fingerprint {
        return Ok(());
    }
    Err(ApiError::conflict(
        "idempotency key already used for a different manifest",
    ))
}

/// Which index a deploy may replace.
#[derive(Clone, Copy)]
enum Replaces<'a> {
    /// Only the one the deploy started from.
    Starting(&'a StartingIndex),
    /// Whatever is there: a deploy without a key replaces the latest one.
    Any,
}

/// A stored manifest that is to become the latest one.
struct Publication<'a> {
    manifest_id: &'a str,
    code_version_id: &'a str,
    deployed_at: DateTime<Utc>,
    replaces: Replaces<'a>,
}

impl<'a> From<&'a ManifestIdempotencyRecord> for Publication<'a> {
    fn from(record: &'a ManifestIdempotencyRecord) -> Self {
        Self {
            manifest_id: &record.manifest_id,
            code_version_id: &record.code_version_id,
            deployed_at: record.deployed_at,
            replaces: Replaces::Starting(&record.starting_index),
        }
    }
}

enum IndexDecision {
    /// The index already names this manifest.
    Current,
    /// The index may be written under this condition.
    Write(WritePrecondition),
}

/// Decides whether a deploy may make its manifest the latest one.
///
/// The order of two deploys is decided by the index version each one started
/// from, never by comparing timestamps or ULIDs.
async fn decide_manifest_index(
    storage: &ScopedStorage,
    publication: &Publication<'_>,
) -> Result<IndexDecision, ApiError> {
    // Read the version before the content: if the version has moved past the
    // starting one, any later content already shows who replaced it.
    let Some(meta) = storage
        .head_raw(MANIFEST_LATEST_INDEX_PATH)
        .await
        .map_err(|e| ApiError::internal(format!("failed to read manifest index: {e}")))?
    else {
        return match publication.replaces {
            Replaces::Any | Replaces::Starting(StartingIndex::Missing) => {
                Ok(IndexDecision::Write(WritePrecondition::DoesNotExist))
            }
            // An index was lost, or may have been. It could have named a newer
            // manifest, so this deploy must not take its place.
            Replaces::Starting(StartingIndex::Version(_) | StartingIndex::Unknown) => {
                Err(ApiError::conflict(format!(
                    "manifest {} cannot be made live: the latest-manifest index is missing, and it may have named a newer manifest; deploy again with a new idempotency key to replace it",
                    publication.manifest_id
                )))
            }
        };
    };
    let replaceable = match publication.replaces {
        Replaces::Starting(StartingIndex::Version(version)) => *version == meta.version,
        Replaces::Starting(StartingIndex::Missing | StartingIndex::Unknown) => false,
        Replaces::Any => true,
    };
    if replaceable {
        return Ok(IndexDecision::Write(WritePrecondition::MatchesVersion(
            meta.version,
        )));
    }

    let bytes = storage
        .get_raw(MANIFEST_LATEST_INDEX_PATH)
        .await
        .map_err(|e| ApiError::internal(format!("failed to read manifest index: {e}")))?;
    let index: LatestManifestIndex = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::internal(format!("failed to parse manifest index: {e}")))?;
    if index.latest_manifest_id == publication.manifest_id {
        return Ok(IndexDecision::Current);
    }
    Err(ApiError::conflict(format!(
        "manifest {} is not live: manifest {} is the latest one; deploy again with a new idempotency key to replace it",
        publication.manifest_id, index.latest_manifest_id
    )))
}

/// Applies an index decision. Returns false if the write was not applied.
async fn write_manifest_index(
    storage: &ScopedStorage,
    publication: &Publication<'_>,
    decision: IndexDecision,
) -> Result<bool, ApiError> {
    let IndexDecision::Write(precondition) = decision else {
        return Ok(true);
    };
    let index = LatestManifestIndex {
        latest_manifest_id: publication.manifest_id.to_string(),
        deployed_at: publication.deployed_at,
    };
    let index_json = serde_json::to_vec(&index)
        .map_err(|e| ApiError::internal(format!("failed to serialize manifest index: {e}")))?;
    let result = storage
        .put_raw(
            MANIFEST_LATEST_INDEX_PATH,
            Bytes::from(index_json),
            precondition,
        )
        .await
        .map_err(|e| ApiError::internal(format!("failed to store manifest index: {e}")))?;
    Ok(matches!(result, WriteResult::Success { .. }))
}

async fn load_schedule_definitions(
    state: &AppState,
    storage: &ScopedStorage,
    schedules: &[ScheduleEntry],
) -> Result<ScheduleDefinitions, ApiError> {
    if schedules.is_empty() {
        return Ok(ScheduleDefinitions::new());
    }
    crate::worker_pull_pilot::require_legacy_flow_writes(&state.config)?;
    let (_, fold) = MicroCompactor::new(storage.clone())
        .load_state_for_legacy_effects()
        .await
        .map_err(|error| {
            crate::orchestration_compaction::map_flow_state_load_error(error, |error| {
                ApiError::internal(format!("failed to load orchestration state: {error}"))
            })
        })?;
    Ok(fold.schedule_definitions)
}

/// Makes a stored manifest the latest one and applies its schedules.
///
/// Every deploy does both under one acquisition of the orchestration compaction
/// lock, including deploys that change no schedule.
async fn publish_deploy(
    state: &AppState,
    storage: &ScopedStorage,
    ctx: &RequestContext,
    publication: &Publication<'_>,
    schedules: &[ScheduleEntry],
) -> Result<(), ApiError> {
    const MAX_ATTEMPTS: usize = 5;

    for _ in 0..MAX_ATTEMPTS {
        let published = if state.config.worker_pull_pilot_path.is_some() {
            // The pilot refuses schedules and Flow writes outside worker pull,
            // so the index is all there is to publish.
            let decision = decide_manifest_index(storage, publication).await?;
            write_manifest_index(storage, publication, decision).await?
        } else {
            let mut lease = acquire_compaction_lease(&state.config, storage.clone()).await?;
            let published =
                publish_deploy_under_lease(state, storage, ctx, publication, schedules, &mut lease)
                    .await;
            lease.release().await;
            published?
        };
        if published {
            return Ok(());
        }
        // Another deploy wrote the index after this lease ended, or the store
        // refused the write without applying it. Start over under a new lease.
    }

    Err(ApiError::conflict(
        "manifest index is being updated; please retry",
    ))
}

/// Returns false if the index write was not applied.
async fn publish_deploy_under_lease(
    state: &AppState,
    storage: &ScopedStorage,
    ctx: &RequestContext,
    publication: &Publication<'_>,
    schedules: &[ScheduleEntry],
    lease: &mut CompactionLease<'_>,
) -> Result<bool, ApiError> {
    // Read the index before the fence. The fence fails if this lease has ended,
    // so a deploy published under a later lease can only come after this read,
    // and then the conditional index write fails. A refused deploy publishes
    // nothing, so it needs no fence.
    let decision = decide_manifest_index(storage, publication).await?;

    // From here on no earlier deploy can change a schedule, even one that was
    // paused just before its last write.
    if let Err(error) = lease.fence_earlier_publishers().await {
        // Without a manifest pointer nobody can publish a schedule, so a deploy
        // without schedules needs no fence.
        let message = error.into_missing_flow_pointer()?;
        if !schedules.is_empty() {
            return Err(ApiError::missing_flow_pointer(message));
        }
    }

    let definitions = load_schedule_definitions(state, storage, schedules).await?;
    let events = schedule_definition_events(ctx, publication, schedules, &definitions);
    if !write_manifest_index(storage, publication, decision).await? {
        return Ok(false);
    }
    if !events.is_empty() {
        lease
            .append_and_compact(events, None)
            .await
            .map_err(OrchestrationCommitError::into_api_error)?;
    }
    Ok(true)
}

/// Finishes a deploy that already has an idempotency record.
async fn replay_deploy(
    state: &AppState,
    storage: &ScopedStorage,
    ctx: &RequestContext,
    record: ManifestIdempotencyRecord,
    schedules: &[ScheduleEntry],
    definitions: &ScheduleDefinitions,
) -> Result<DeployManifestResponse, ApiError> {
    let publication = Publication::from(&record);
    // A finished or superseded deploy needs neither the lock nor a write.
    let finished = matches!(
        decide_manifest_index(storage, &publication).await?,
        IndexDecision::Current
    ) && schedule_definition_events(ctx, &publication, schedules, definitions)
        .is_empty();
    if !finished {
        publish_deploy(state, storage, ctx, &publication, schedules).await?;
    }
    Ok(record.into())
}

fn schedule_definition_events(
    ctx: &RequestContext,
    publication: &Publication<'_>,
    schedules: &[ScheduleEntry],
    definitions: &ScheduleDefinitions,
) -> Vec<OrchestrationEvent> {
    let normalize_asset_selection = |values: &[String]| -> Vec<String> {
        let mut values = values.to_vec();
        values.sort();
        values
    };

    let mut events: Vec<OrchestrationEvent> = Vec::new();
    for schedule in schedules {
        let schedule_cron_expression = schedule.cron.as_str();
        let existing = definitions.get(schedule.id.as_str());

        let enabled = existing.is_none_or(|row| row.enabled);
        let catchup_window_minutes = existing.map_or(0, |row| row.catchup_window_minutes);
        let max_catchup_ticks = existing.map_or(1, |row| row.max_catchup_ticks);

        let needs_upsert = existing.is_none_or(|row| {
            row.cron_expression != schedule_cron_expression
                || row.timezone != schedule.timezone
                || row.enabled != enabled
                || row.catchup_window_minutes != catchup_window_minutes
                || row.max_catchup_ticks != max_catchup_ticks
                || normalize_asset_selection(&row.asset_selection)
                    != normalize_asset_selection(&schedule.assets)
        });

        if !needs_upsert {
            continue;
        }

        let mut event = OrchestrationEvent::new(
            &ctx.tenant,
            &ctx.workspace,
            OrchestrationEventData::ScheduleDefinitionUpserted {
                schedule_id: schedule.id.clone(),
                cron_expression: schedule.cron.clone(),
                timezone: schedule.timezone.clone(),
                catchup_window_minutes,
                asset_selection: schedule.assets.clone(),
                max_catchup_ticks,
                enabled,
                code_version: Some(publication.code_version_id.to_string()),
            },
        );

        if let Some(existing) = existing {
            while event.event_id <= existing.row_version {
                event.event_id = Ulid::new().to_string();
            }
        }

        event.idempotency_key = format!(
            "sched_def_manifest:{}:{}",
            publication.manifest_id, schedule.id
        );
        events.push(event);
    }

    events
}

// ============================================================================
// Route Handlers
// ============================================================================

/// Deploy a new manifest.
///
/// Uploads and registers an asset manifest for the workspace.
#[utoipa::path(
    post,
    path = "/api/v1/workspaces/{workspace_id}/manifests",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("Idempotency-Key" = Option<String>, Header, description = "Optional idempotency key for manifest deployment retries")
    ),
    request_body = DeployManifestRequest,
    responses(
        (status = 200, description = "Idempotent replay: the original deploy, whose manifest is the latest one", body = DeployManifestResponse),
        (status = 201, description = "Manifest deployed", body = DeployManifestResponse),
        (status = 400, description = "Invalid manifest", body = ApiErrorBody),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
        (status = 409, description = "Idempotency key used for a different manifest, another manifest deployed since this keyed deploy began, a latest-manifest index that has gone missing since then, orchestration state that is missing for a manifest with schedules, or an orchestration lock that stayed held or was lost during the deploy. The manifest can already be live; the API guide says how to retry", body = ApiErrorBody),
        (status = 500, description = "Internal error, such as a storage or compactor failure. The manifest can already be live without its schedule changes; the API guide says how to retry", body = ApiErrorBody),
    ),
    tag = "Manifests",
    security(
        ("bearerAuth" = [])
    )
)]
#[allow(clippy::too_many_lines)]
pub(crate) async fn deploy_manifest(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
    Json(request): Json<DeployManifestRequest>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        code_version = %request.code_version_id,
        asset_count = request.assets.len(),
        "Deploying manifest"
    );

    ensure_workspace(&ctx, &workspace_id)?;
    validate_manifest(&request)?;
    let pilot = state.worker_pull_pilot();
    if pilot.is_some() && !request.schedules.is_empty() {
        return Err(ApiError::conflict(
            "manifest schedules are unsupported in the worker-pull pilot",
        ));
    }
    for asset in &request.assets {
        let snapshot =
            crate::worker_pull_pilot::snapshot::declaration(&asset.io, !asset.publishes_output)?;
        if let Some(pilot) = pilot {
            crate::worker_pull_pilot::ExecutionLimits::parse(&asset.execution)?;
            if snapshot.is_none() {
                crate::worker_pull_pilot::validate_pilot_output(
                    &asset.io,
                    pilot.native_delta_table_id,
                    asset.publishes_output,
                )?;
            }
        } else if snapshot.is_some() {
            return Err(ApiError::bad_request(
                "managed Delta input requires worker-pull",
            ));
        }
    }

    let fingerprint = compute_fingerprint(&request)?;
    let idempotency_key = ctx.idempotency_key.clone();

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    let existing = match idempotency_key.as_deref() {
        Some(key) => load_idempotency_record(&storage, key).await?,
        None => None,
    };
    if let Some(record) = &existing {
        ensure_same_manifest(record, &fingerprint)?;
    }

    // Refuse before writing anything if the schedules cannot be applied. A new
    // deploy compares them again under the lock.
    let definitions =
        load_schedule_definitions(state.as_ref(), &storage, &request.schedules).await?;

    if let Some(record) = existing {
        let response = replay_deploy(
            state.as_ref(),
            &storage,
            &ctx,
            record,
            &request.schedules,
            &definitions,
        )
        .await?;
        return Ok((axum::http::StatusCode::OK, Json(response)));
    }

    // A keyed deploy may only replace the index it started from.
    let starting_index = if idempotency_key.is_some() {
        storage
            .head_raw(MANIFEST_LATEST_INDEX_PATH)
            .await
            .map_err(|e| ApiError::internal(format!("failed to read manifest index: {e}")))?
            .map_or(StartingIndex::Missing, |meta| {
                StartingIndex::Version(meta.version)
            })
    } else {
        StartingIndex::Unknown
    };

    // Generate IDs
    let manifest_id = Ulid::new().to_string();
    let now = Utc::now();
    let deployed_by = request
        .deployed_by
        .clone()
        .or_else(|| ctx.user_id.clone())
        .unwrap_or_else(|| "api".to_string());

    // Create stored manifest
    let stored = StoredManifest {
        manifest_id: manifest_id.clone(),
        tenant_id: ctx.tenant.clone(),
        workspace_id: workspace_id.clone(),
        manifest_version: request.manifest_version.clone(),
        code_version_id: request.code_version_id.clone(),
        fingerprint: fingerprint.clone(),
        git: request.git.clone(),
        assets: request.assets.clone(),
        schedules: request.schedules.clone(),
        deployed_at: now,
        deployed_by: deployed_by.clone(),
        metadata: request.metadata.clone(),
    };

    let manifest_json = serde_json::to_string_pretty(&stored)
        .map_err(|e| ApiError::internal(format!("failed to serialize manifest: {e}")))?;

    let path = manifest_path(&manifest_id);
    let result = storage
        .put_raw(
            &path,
            Bytes::from(manifest_json),
            WritePrecondition::DoesNotExist,
        )
        .await
        .map_err(|e| ApiError::internal(format!("failed to store manifest: {e}")))?;

    if matches!(result, WriteResult::PreconditionFailed { .. }) {
        return Err(ApiError::conflict("manifest already exists; please retry"));
    }

    if let Some(key) = idempotency_key {
        let record = ManifestIdempotencyRecord {
            idempotency_key: key.clone(),
            manifest_id: manifest_id.clone(),
            workspace_id: workspace_id.clone(),
            code_version_id: request.code_version_id.clone(),
            fingerprint: fingerprint.clone(),
            asset_count: u32::try_from(request.assets.len()).unwrap_or(u32::MAX),
            deployed_at: now,
            starting_index,
        };

        let record_json = serde_json::to_string(&record).map_err(|e| {
            ApiError::internal(format!("failed to serialize idempotency record: {e}"))
        })?;
        let record_path = manifest_idempotency_path(&key);
        let record_result = storage
            .put_raw(
                &record_path,
                Bytes::from(record_json),
                WritePrecondition::DoesNotExist,
            )
            .await
            .map_err(|e| ApiError::internal(format!("failed to store idempotency record: {e}")))?;

        if matches!(record_result, WriteResult::PreconditionFailed { .. }) {
            tracing::warn!(
                idempotency_key = %key,
                manifest_id = %manifest_id,
                "idempotency record already exists after manifest write"
            );
            // A concurrent attempt with this key recorded its manifest first,
            // so this attempt settles on that one.
            let winner = load_idempotency_record(&storage, &key)
                .await?
                .ok_or_else(|| ApiError::conflict("idempotency record changed; please retry"))?;
            ensure_same_manifest(&winner, &fingerprint)?;
            let response = replay_deploy(
                state.as_ref(),
                &storage,
                &ctx,
                winner,
                &request.schedules,
                &definitions,
            )
            .await?;
            return Ok((axum::http::StatusCode::OK, Json(response)));
        }

        publish_deploy(
            state.as_ref(),
            &storage,
            &ctx,
            &Publication::from(&record),
            &request.schedules,
        )
        .await?;
    } else {
        let publication = Publication {
            manifest_id: &manifest_id,
            code_version_id: &request.code_version_id,
            deployed_at: now,
            replaces: Replaces::Any,
        };
        publish_deploy(
            state.as_ref(),
            &storage,
            &ctx,
            &publication,
            &request.schedules,
        )
        .await?;
    }

    tracing::info!(
        manifest_id = %manifest_id,
        fingerprint = %fingerprint,
        "Manifest deployed successfully"
    );

    Ok((
        axum::http::StatusCode::CREATED,
        Json(DeployManifestResponse {
            manifest_id,
            workspace_id,
            code_version_id: request.code_version_id,
            fingerprint,
            asset_count: u32::try_from(request.assets.len()).unwrap_or(u32::MAX),
            deployed_at: now,
        }),
    ))
}

/// Get manifest by ID.
///
/// Returns the full manifest including all asset definitions.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/manifests/{manifest_id}",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID"),
        ("manifest_id" = String, Path, description = "Manifest ID")
    ),
    responses(
        (status = 200, description = "Manifest details", body = StoredManifest),
        (status = 404, description = "Manifest not found", body = ApiErrorBody),
    ),
    tag = "Manifests",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn get_manifest(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path((workspace_id, manifest_id)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        manifest_id = %manifest_id,
        "Getting manifest"
    );

    ensure_workspace(&ctx, &workspace_id)?;

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    let path = manifest_path(&manifest_id);
    let bytes = match storage.get_raw(&path).await {
        Ok(bytes) => bytes,
        Err(CoreError::NotFound(_) | CoreError::ResourceNotFound { .. }) => {
            return Err(ApiError::not_found(format!(
                "manifest not found: {manifest_id}"
            )));
        }
        Err(err) => {
            return Err(ApiError::internal(format!(
                "failed to read manifest: {err}"
            )));
        }
    };

    let manifest: StoredManifest = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::internal(format!("failed to parse manifest: {e}")))?;

    Ok(Json(manifest))
}

/// List manifests.
///
/// Returns a list of deployed manifests for the workspace.
#[utoipa::path(
    get,
    path = "/api/v1/workspaces/{workspace_id}/manifests",
    params(
        ("workspace_id" = String, Path, description = "Workspace ID")
    ),
    responses(
        (status = 200, description = "List of manifests", body = ListManifestsResponse),
        (status = 404, description = "Workspace not found", body = ApiErrorBody),
    ),
    tag = "Manifests",
    security(
        ("bearerAuth" = [])
    )
)]
pub(crate) async fn list_manifests(
    State(state): State<Arc<AppState>>,
    ctx: RequestContext,
    Path(workspace_id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    tracing::info!(
        workspace_id = %workspace_id,
        "Listing manifests"
    );

    ensure_workspace(&ctx, &workspace_id)?;

    let backend = state.storage_backend()?;
    let storage = ctx.scoped_storage(backend)?;

    // List manifest files
    let prefix = MANIFEST_PREFIX;
    let entries = storage
        .list_meta(prefix)
        .await
        .map_err(|e| ApiError::internal(format!("failed to list manifests: {e}")))?;

    let mut manifests = Vec::new();
    for entry in entries {
        let path = entry.path.as_str();
        // Skip non-JSON files, potential index files, and the ADR-045
        // format-capability marker, which shares the prefix but is no
        // deploy manifest.
        let is_json = std::path::Path::new(path)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"));
        if !is_json
            || path.ends_with("_index.json")
            || path.starts_with(MANIFEST_IDEMPOTENCY_PREFIX)
            || path == arco_catalog::authz::formats::FORMAT_MARKER_PATH
        {
            continue;
        }

        let bytes = match storage.get_raw(path).await {
            Ok(b) => b,
            Err(err) => {
                tracing::warn!(path = %path, error = ?err, "failed to read manifest; skipping");
                continue;
            }
        };

        let stored: StoredManifest = match serde_json::from_slice(&bytes) {
            Ok(m) => m,
            Err(err) => {
                tracing::warn!(path = %path, error = ?err, "failed to parse manifest; skipping");
                continue;
            }
        };

        manifests.push(ManifestListItem {
            manifest_id: stored.manifest_id,
            code_version_id: stored.code_version_id,
            fingerprint: stored.fingerprint,
            asset_count: u32::try_from(stored.assets.len()).unwrap_or(u32::MAX),
            git_branch: if stored.git.branch.is_empty() {
                None
            } else {
                Some(stored.git.branch)
            },
            git_commit: if stored.git.commit_sha.is_empty() {
                None
            } else {
                Some(stored.git.commit_sha)
            },
            deployed_at: stored.deployed_at,
            deployed_by: stored.deployed_by,
        });
    }

    // Sort by deployed_at descending
    manifests.sort_by_key(|manifest| std::cmp::Reverse(manifest.deployed_at));

    Ok(Json(ListManifestsResponse { manifests }))
}

// ============================================================================
// Router
// ============================================================================

/// Creates the manifest routes.
pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/workspaces/:workspace_id/manifests", post(deploy_manifest))
        .route("/workspaces/:workspace_id/manifests", get(list_manifests))
        .route(
            "/workspaces/:workspace_id/manifests/:manifest_id",
            get(get_manifest),
        )
        .layer(DefaultBodyLimit::max(MAX_MANIFEST_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deploy_request_deserialization() {
        let json = r#"{
            "manifestVersion": "1.0",
            "codeVersionId": "abc123",
            "git": {
                "branch": "main",
                "commitSha": "abc123def456"
            },
            "assets": [{
                "key": {"namespace": "analytics", "name": "users"},
                "id": "01HQXYZ123",
                "description": "User analytics asset"
            }]
        }"#;

        let request: DeployManifestRequest = serde_json::from_str(json).expect("deserialize");
        assert_eq!(request.manifest_version, "1.0");
        assert_eq!(request.assets.len(), 1);
        assert_eq!(request.assets[0].key.namespace, "analytics");
        assert_eq!(request.assets[0].key.name, "users");
        assert!(request.assets[0].publishes_output);
        assert_eq!(
            serde_json::to_string(&request.assets[0]).unwrap(),
            r#"{"key":{"namespace":"analytics","name":"users"},"id":"01HQXYZ123","description":"User analytics asset","owners":[],"tags":null,"partitioning":null,"dependencies":[],"code":null,"checks":[],"execution":null,"resources":null,"io":null,"transformFingerprint":""}"#
        );
        assert!(
            serde_json::to_value(&request.assets[0])
                .unwrap()
                .get("publishesOutput")
                .is_none()
        );
    }

    #[test]
    fn computation_only_rejects_native_destination() {
        let request: DeployManifestRequest = serde_json::from_value(serde_json::json!({
            "manifestVersion": "1.0", "codeVersionId": "v1", "assets": [{
                "key": {"namespace": "analytics", "name": "users"}, "id": "asset1",
                "publishesOutput": false,
                "io": {"format": "delta", "tableId": "00000000-0000-4000-8000-000000000001"}
            }]
        }))
        .unwrap();
        let err = validate_manifest(&request).expect_err("conflicting output");
        assert!(err.message().contains("publishesOutput=false"));
        let mut malformed = request;
        malformed.assets[0].io["extra"] = serde_json::json!(true);
        assert!(validate_manifest(&malformed).is_err());
    }

    #[test]
    fn test_stored_manifest_serialization() {
        let stored = StoredManifest {
            manifest_id: "01HQXYZ123".to_string(),
            tenant_id: "tenant-1".to_string(),
            workspace_id: "workspace-1".to_string(),
            manifest_version: "1.0".to_string(),
            code_version_id: "abc123".to_string(),
            fingerprint: "deadbeef".to_string(),
            git: GitContext {
                branch: "main".to_string(),
                commit_sha: "abc123".to_string(),
                ..Default::default()
            },
            assets: vec![],
            schedules: vec![],
            deployed_at: Utc::now(),
            deployed_by: "test-user".to_string(),
            metadata: serde_json::Value::Null,
        };

        let json = serde_json::to_string(&stored).expect("serialize");
        assert!(json.contains("manifestId"));
        assert!(json.contains("workspaceId"));
    }
}
