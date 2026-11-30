//! Interim manifest planning boundary until the embedded engine owns automation planning.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use arco_core::partition::{PartitionKey, ScalarValue};
use arco_core::{ApiPaths, ScopedStorage, WritePrecondition, WriteResult};
use bytes::Bytes;
use chrono::{DateTime, Datelike, Duration, Months, NaiveDate, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::accepted_plan::{
    AcceptedManifestRef, AcceptedRunPlan, load_accepted_run_plan, plan_path, read_metadata,
};
use super::events::{OrchestrationEvent, OrchestrationEventData, TriggerInfo};
use super::{AssetGraph, SelectionOptions, build_task_defs_for_selection, canonicalize_asset_key};
use crate::error::{Error, Result};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManifestIndex {
    latest_manifest_id: String,
    #[serde(rename = "deployedAt")]
    _deployed_at: DateTime<Utc>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManifestDocument {
    manifest_id: String,
    tenant_id: String,
    workspace_id: String,
    #[serde(rename = "manifestVersion")]
    _manifest_version: String,
    code_version_id: String,
    #[serde(rename = "fingerprint")]
    _fingerprint: String,
    #[serde(rename = "git")]
    _git: ManifestGit,
    assets: Vec<AssetDeclaration>,
    #[serde(rename = "schedules")]
    _schedules: Vec<ManifestSchedule>,
    #[serde(rename = "deployedAt")]
    _deployed_at: DateTime<Utc>,
    #[serde(rename = "deployedBy")]
    _deployed_by: String,
    #[serde(rename = "metadata")]
    _metadata: Value,
}

#[derive(Deserialize)]
struct ManifestGit {
    #[serde(default, rename = "repository")]
    _repository: String,
    #[serde(default, rename = "branch")]
    _branch: String,
    #[serde(default, rename = "commitSha")]
    _commit_sha: String,
    #[serde(default, rename = "commitMessage")]
    _commit_message: String,
    #[serde(default, rename = "author")]
    _author: String,
    #[serde(default, rename = "dirty")]
    _dirty: bool,
}

#[derive(Deserialize)]
struct ManifestSchedule {
    #[serde(rename = "id")]
    _id: String,
    #[serde(rename = "cron")]
    _cron: String,
    #[serde(rename = "assets")]
    _assets: Vec<String>,
    #[serde(default, rename = "timezone")]
    _timezone: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AssetDeclaration {
    key: AssetKey,
    id: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    owners: Vec<String>,
    #[serde(default)]
    tags: Value,
    #[serde(default)]
    partitioning: Value,
    #[serde(default)]
    dependencies: Vec<AssetDependency>,
    #[serde(default)]
    code: Value,
    #[serde(default)]
    checks: Vec<Value>,
    #[serde(default)]
    execution: Value,
    #[serde(default)]
    resources: Value,
    #[serde(default)]
    io: Value,
    #[serde(default = "publishes_output_default", skip_serializing_if = "is_true")]
    publishes_output: bool,
    #[serde(default)]
    transform_fingerprint: String,
}

#[derive(Serialize, Deserialize)]
struct AssetKey {
    namespace: String,
    name: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AssetDependency {
    upstream_key: AssetKey,
    #[serde(default)]
    parameter_name: String,
    #[serde(default)]
    mapping: String,
}

const fn publishes_output_default() -> bool {
    true
}

#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_true(value: &bool) -> bool {
    *value
}

fn canonical_key(key: &AssetKey) -> std::result::Result<String, String> {
    canonicalize_asset_key(&format!("{}/{}", key.namespace, key.name))
}

/// Immutable view of the deployed manifest for one acceptance attempt.
pub struct ManifestSnapshot {
    /// Exact stored manifest identity.
    pub manifest: AcceptedManifestRef,
    /// Code version declared by the manifest.
    pub code_version_id: String,
    /// Manifest dependency graph.
    pub graph: AssetGraph,
    /// Execution declarations keyed by canonical asset key.
    pub task_payloads: BTreeMap<String, Value>,
    /// Partition declarations keyed by canonical asset key.
    pub partitioning: BTreeMap<String, Value>,
}

/// Automation request to plan against one deployed manifest snapshot.
pub struct AutomationPlanRequest<'a> {
    /// Tenant scope.
    pub tenant: &'a str,
    /// Workspace scope.
    pub workspace: &'a str,
    /// Deterministic run identifier.
    pub run_id: &'a str,
    /// Deterministic plan identifier.
    pub plan_id: &'a str,
    /// Idempotent run key.
    pub run_key: &'a str,
    /// Selected root assets.
    pub selection: &'a [String],
    /// Selected partitions; this run may contain at most one.
    pub partitions: Option<&'a [String]>,
    /// Trigger source frozen with the run.
    pub trigger: TriggerInfo,
    /// Run labels frozen with the run.
    pub labels: HashMap<String, String>,
    /// Cutoff for legacy time-string partition values.
    pub partition_time_string_cutoff: Option<DateTime<Utc>>,
}

/// Constructs the immutable execution intent for an automation request.
///
/// # Errors
/// Rejects unknown assets, incompatible partitions, and missing execution declarations.
pub fn plan_automation(
    snapshot: ManifestSnapshot,
    request: AutomationPlanRequest<'_>,
) -> Result<AcceptedRunPlan> {
    let roots = request
        .selection
        .iter()
        .map(|root| canonicalize_asset_key(root).map_err(Error::configuration))
        .collect::<Result<BTreeSet<_>>>()?
        .into_iter()
        .collect::<Vec<_>>();
    if roots.is_empty()
        || roots
            .iter()
            .any(|root| !snapshot.task_payloads.contains_key(root))
    {
        return Err(Error::configuration(
            "automation selection contains no assets or an unknown asset",
        ));
    }
    let partition = match request.partitions {
        None | Some([]) => None,
        Some([key]) => Some(snapshot.validate_partition_key(
            &roots,
            key,
            request.partition_time_string_cutoff,
        )?),
        Some(_) => {
            return Err(Error::configuration(
                "automation run requires at most one partition key",
            ));
        }
    };
    let tasks = build_task_defs_for_selection(
        &snapshot.graph,
        &roots,
        SelectionOptions {
            include_upstream: true,
            include_downstream: false,
        },
        partition.as_deref(),
    )
    .map_err(Error::configuration)?;
    let task_payloads = tasks
        .iter()
        .map(|task| {
            snapshot
                .task_payloads
                .get(&task.key)
                .cloned()
                .map(|payload| (task.key.clone(), payload))
                .ok_or_else(|| Error::configuration("planned task has no manifest declaration"))
        })
        .collect::<Result<_>>()?;
    let triggered = OrchestrationEvent::new(
        request.tenant,
        request.workspace,
        OrchestrationEventData::RunTriggered {
            run_id: request.run_id.to_string(),
            plan_id: request.plan_id.to_string(),
            trigger: request.trigger,
            root_assets: roots,
            run_key: Some(request.run_key.to_string()),
            labels: request.labels,
            code_version: Some(snapshot.code_version_id),
        },
    );
    let planned = OrchestrationEvent::new(
        request.tenant,
        request.workspace,
        OrchestrationEventData::PlanCreated {
            run_id: request.run_id.to_string(),
            plan_id: request.plan_id.to_string(),
            tasks,
        },
    );
    Ok(AcceptedRunPlan {
        version: 1,
        manifest: Some(snapshot.manifest),
        native_delta: None,
        events: vec![triggered, planned],
        task_payloads,
    })
}

impl ManifestSnapshot {
    /// Parses the exact stored manifest used to plan a run.
    ///
    /// # Errors
    /// Rejects invalid manifest content or an identity or scope mismatch.
    pub fn from_bytes(tenant: &str, workspace: &str, id: &str, bytes: &[u8]) -> Result<Self> {
        let document: ManifestDocument = serde_json::from_slice(bytes)
            .map_err(|error| Error::serialization(format!("invalid deployed manifest: {error}")))?;
        if document.manifest_id != id
            || document.tenant_id != tenant
            || document.workspace_id != workspace
        {
            return Err(Error::configuration(
                "deployed manifest identity or scope mismatch",
            ));
        }
        let manifest = AcceptedManifestRef {
            manifest_id: id.to_string(),
            sha256: hex::encode(Sha256::digest(bytes)),
        };
        let keys = document
            .assets
            .iter()
            .map(|asset| {
                canonical_key(&asset.key).map_err(|error| {
                    Error::configuration(format!("invalid asset key in manifest {id}: {error}"))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut graph_assets = Vec::with_capacity(document.assets.len());
        let mut task_payloads = BTreeMap::new();
        let mut partitioning = BTreeMap::new();
        for (asset, key) in document.assets.into_iter().zip(keys) {
            let upstream = asset
                .dependencies
                .iter()
                .map(|dep| {
                    canonical_key(&dep.upstream_key).map_err(|error| {
                        Error::configuration(format!(
                            "invalid asset dependency key in manifest {id}: {error}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            graph_assets.push(ManifestAsset {
                key: key.clone(),
                upstream,
                publishes_output: asset.publishes_output,
            });
            partitioning.insert(key.clone(), asset.partitioning.clone());
            task_payloads.insert(
                key,
                serde_json::json!({"version": 1, "manifest": manifest, "asset": asset}),
            );
        }
        Ok(Self {
            graph: build_manifest_graph(id, &graph_assets),
            manifest,
            code_version_id: document.code_version_id,
            task_payloads,
            partitioning,
        })
    }

    /// Resolves an inclusive range over a manifest's single partition dimension.
    ///
    /// # Errors
    /// Rejects unknown assets, unsupported dimensions or invalid bounds.
    #[allow(clippy::too_many_lines)]
    pub fn partition_range(&self, asset: &str, start: &str, end: &str) -> Result<Vec<String>> {
        let asset = canonicalize_asset_key(asset).map_err(Error::configuration)?;
        let spec = self
            .partitioning
            .get(&asset)
            .ok_or_else(|| Error::configuration(format!("unknown backfill asset: {asset}")))?;
        let dimensions = spec
            .get("dimensions")
            .and_then(Value::as_array)
            .filter(|dimensions| dimensions.len() == 1)
            .ok_or_else(|| {
                Error::configuration("range backfills require one partition dimension")
            })?;
        let [dimension] = dimensions.as_slice() else {
            return Err(Error::configuration(
                "range backfills require one partition dimension",
            ));
        };
        let name = dimension
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::configuration("partition dimension has no name"))?;
        let kind = dimension
            .get("kind")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::configuration("partition dimension has no kind"))?;
        let mut values = Vec::new();
        match kind {
            "static" => {
                let allowed = dimension
                    .get("values")
                    .and_then(Value::as_array)
                    .filter(|values| !values.is_empty())
                    .ok_or_else(|| {
                        Error::configuration("static range requires declared partition values")
                    })?;
                if start > end {
                    return Err(Error::configuration("partition range start exceeds end"));
                }
                for value in allowed {
                    let value = value.as_str().ok_or_else(|| {
                        Error::configuration("static partition value must be a string")
                    })?;
                    if value >= start && value <= end {
                        values.push(ScalarValue::String(value.to_string()));
                    }
                }
                values.sort();
                values.dedup();
            }
            "time" => {
                let granularity = dimension
                    .get("granularity")
                    .and_then(Value::as_str)
                    .unwrap_or("day");
                if granularity == "hour" {
                    let parse = |value: &str| -> Result<DateTime<Utc>> {
                        let time = DateTime::parse_from_rfc3339(value)
                            .map_err(|_| {
                                Error::configuration(
                                    "hourly range bounds must be RFC3339 timestamps",
                                )
                            })?
                            .with_timezone(&Utc);
                        if time.minute() != 0 || time.second() != 0 || time.nanosecond() != 0 {
                            return Err(Error::configuration(
                                "hourly range bounds must align to the hour",
                            ));
                        }
                        Ok(time)
                    };
                    let mut current = parse(start)?;
                    let end = parse(end)?;
                    if current > end {
                        return Err(Error::configuration("partition range start exceeds end"));
                    }
                    while current <= end {
                        if values.len() >= 1_000_000 {
                            return Err(Error::configuration(
                                "partition range exceeds one million keys",
                            ));
                        }
                        values.push(ScalarValue::Timestamp(
                            current.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
                        ));
                        current = current
                            .checked_add_signed(Duration::hours(1))
                            .ok_or_else(|| Error::configuration("partition range overflows"))?;
                    }
                } else {
                    let format = match granularity {
                        "day" => "%Y-%m-%d",
                        "month" => "%Y-%m",
                        "year" => "%Y",
                        _ => {
                            return Err(Error::configuration(format!(
                                "unsupported time granularity: {granularity}"
                            )));
                        }
                    };
                    let parse = |value: &str| -> Result<NaiveDate> {
                        let full = match granularity {
                            "month" => format!("{value}-01"),
                            "year" => format!("{value}-01-01"),
                            _ => value.to_string(),
                        };
                        NaiveDate::parse_from_str(&full, "%Y-%m-%d").map_err(|_| {
                            Error::configuration(format!("invalid {granularity} partition bound"))
                        })
                    };
                    let mut current = parse(start)?;
                    let end = parse(end)?;
                    if current > end {
                        return Err(Error::configuration("partition range start exceeds end"));
                    }
                    while current <= end {
                        if values.len() >= 1_000_000 {
                            return Err(Error::configuration(
                                "partition range exceeds one million keys",
                            ));
                        }
                        let value = current.format(format).to_string();
                        values.push(if granularity == "day" {
                            ScalarValue::Date(value)
                        } else {
                            ScalarValue::String(value)
                        });
                        current = match granularity {
                            "day" => current.succ_opt(),
                            "month" => current.checked_add_months(Months::new(1)),
                            "year" => current.with_year(current.year() + 1),
                            _ => None,
                        }
                        .ok_or_else(|| Error::configuration("partition range overflows"))?;
                    }
                }
            }
            _ => {
                return Err(Error::configuration(format!(
                    "unsupported range partition kind: {kind}"
                )));
            }
        }
        values
            .into_iter()
            .map(|value| {
                let mut key = PartitionKey::new();
                key.insert(name, value);
                let canonical = key.canonical_string();
                if canonical.len() > 1024 {
                    return Err(Error::configuration("partition key exceeds 1024 bytes"));
                }
                PartitionKey::parse(&canonical).map_err(|error| {
                    Error::configuration(format!("invalid partition dimension: {error}"))
                })?;
                Ok(canonical)
            })
            .collect()
    }

    /// Validates a canonical partition key against the selected root assets.
    ///
    /// # Errors
    /// Rejects keys incompatible with the deployed partition declarations.
    #[allow(clippy::too_many_lines)]
    pub fn validate_partition_key(
        &self,
        roots: &[String],
        raw: &str,
        cutoff: Option<DateTime<Utc>>,
    ) -> Result<String> {
        if raw.len() > 1024 {
            return Err(Error::configuration("partition key exceeds 1024 bytes"));
        }
        let key = PartitionKey::parse(raw)
            .map_err(|error| Error::configuration(format!("invalid partition key: {error}")))?;
        if key.is_empty() || key.canonical_string() != raw {
            return Err(Error::configuration(
                "partition key must be nonempty and canonical",
            ));
        }
        let mut signature = None;
        let mut normalized = PartitionKey::new();
        for root in roots {
            let spec = self
                .partitioning
                .get(root)
                .ok_or_else(|| Error::configuration("unknown partitioned asset"))?;
            let dimensions = spec
                .get("dimensions")
                .and_then(Value::as_array)
                .filter(|dimensions| !dimensions.is_empty())
                .ok_or_else(|| {
                    Error::configuration("partition key provided for unpartitioned asset")
                })?;
            let mut actual = BTreeMap::new();
            for dimension in dimensions {
                let name = dimension
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::configuration("partition dimension has no name"))?;
                let kind = dimension
                    .get("kind")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::configuration("partition dimension has no kind"))?;
                let granularity = dimension.get("granularity").and_then(Value::as_str);
                let value = key.get(name).ok_or_else(|| {
                    Error::configuration("partition key dimensions do not match manifest")
                })?;
                let normalized_value = match (kind, value) {
                    ("static", ScalarValue::String(value)) => {
                        if let Some(allowed) = dimension
                            .get("values")
                            .and_then(Value::as_array)
                            .filter(|v| !v.is_empty())
                        {
                            if !allowed
                                .iter()
                                .any(|candidate| candidate.as_str() == Some(value.as_str()))
                            {
                                return Err(Error::configuration(format!(
                                    "partition value is not allowed for {name}"
                                )));
                            }
                        }
                        ScalarValue::String(value.clone())
                    }
                    ("tenant", ScalarValue::String(value)) => ScalarValue::String(value.clone()),
                    ("time", ScalarValue::Date(_))
                        if granularity.is_none_or(|value| value == "day") =>
                    {
                        value.clone()
                    }
                    ("time", ScalarValue::Timestamp(value))
                        if granularity.is_none_or(|value| value == "hour") =>
                    {
                        if granularity == Some("hour") {
                            let time = DateTime::parse_from_rfc3339(value)
                                .map_err(|_| Error::configuration("invalid partition timestamp"))?
                                .with_timezone(&Utc);
                            if time.minute() != 0 || time.second() != 0 || time.nanosecond() != 0 {
                                return Err(Error::configuration(
                                    "hourly partition must align to the hour",
                                ));
                            }
                        }
                        ScalarValue::Timestamp(value.clone())
                    }
                    ("time", ScalarValue::String(value))
                        if matches!(granularity, Some("month" | "year")) =>
                    {
                        let format = if granularity == Some("month") {
                            format!("{value}-01")
                        } else {
                            format!("{value}-01-01")
                        };
                        NaiveDate::parse_from_str(&format, "%Y-%m-%d")
                            .map_err(|_| Error::configuration("invalid time partition value"))?;
                        ScalarValue::String(value.clone())
                    }
                    ("time", ScalarValue::String(value)) => {
                        if cutoff.is_some_and(|cutoff| Utc::now() >= cutoff) {
                            return Err(Error::configuration(
                                "time partition values must use d:/t: tags",
                            ));
                        }
                        if granularity.is_none_or(|g| g == "day") {
                            if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                                ScalarValue::Date(date.format("%Y-%m-%d").to_string())
                            } else if granularity == Some("day") {
                                return Err(Error::configuration("invalid daily partition value"));
                            } else {
                                let time = DateTime::parse_from_rfc3339(value)
                                    .map_err(|_| {
                                        Error::configuration("invalid time partition value")
                                    })?
                                    .with_timezone(&Utc);
                                ScalarValue::Timestamp(
                                    time.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
                                )
                            }
                        } else if granularity == Some("hour") {
                            let time = DateTime::parse_from_rfc3339(value)
                                .map_err(|_| {
                                    Error::configuration("invalid hourly partition value")
                                })?
                                .with_timezone(&Utc);
                            if time.minute() != 0 || time.second() != 0 || time.nanosecond() != 0 {
                                return Err(Error::configuration(
                                    "hourly partition must align to the hour",
                                ));
                            }
                            ScalarValue::Timestamp(
                                time.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
                            )
                        } else {
                            return Err(Error::configuration(
                                "unsupported time partition granularity",
                            ));
                        }
                    }
                    _ => {
                        return Err(Error::configuration(format!(
                            "invalid value for partition dimension {name}"
                        )));
                    }
                };
                normalized.insert(name, normalized_value);
                let allowed = dimension
                    .get("values")
                    .and_then(Value::as_array)
                    .filter(|values| !values.is_empty())
                    .map(|values| {
                        values
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect::<BTreeSet<_>>()
                    });
                actual.insert(
                    name.to_string(),
                    (kind.to_string(), granularity.map(str::to_string), allowed),
                );
            }
            if key.len() != actual.len() {
                return Err(Error::configuration(
                    "partition key dimensions do not match manifest",
                ));
            }
            if signature.as_ref().is_some_and(|other| other != &actual) {
                return Err(Error::configuration(
                    "partitioned root assets must share identical partitioning",
                ));
            }
            signature = Some(actual);
        }
        Ok(normalized.canonical_string())
    }
}

/// Reads the current deployed manifest, without falling back on storage failures.
///
/// # Errors
/// Returns an error if the index or manifest is absent, unreadable, invalid, or cross-scope.
pub async fn load_deployed_manifest(storage: &ScopedStorage) -> Result<ManifestSnapshot> {
    let index = read_metadata(storage, ApiPaths::manifest_latest_index_path()).await?;
    let index: ManifestIndex = serde_json::from_slice(&index).map_err(|error| {
        Error::serialization(format!("invalid deployed manifest index: {error}"))
    })?;
    let id = &index.latest_manifest_id;
    if id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::configuration("invalid deployed manifest identifier"));
    }
    let bytes = read_metadata(storage, &ApiPaths::manifest_path(id)).await?;
    ManifestSnapshot::from_bytes(storage.tenant_id(), storage.workspace_id(), id, &bytes)
}

fn backfill_manifest_path(backfill_id: &str) -> Result<String> {
    if backfill_id.is_empty()
        || !backfill_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::configuration("invalid backfill identifier"));
    }
    Ok(format!("backfill_planning/{backfill_id}.json"))
}

/// Persists the manifest that defines a backfill's range or filter.
///
/// Concurrent attempts recover the first persisted reference.
///
/// # Errors
/// Returns an error if the reference cannot be persisted or recovered.
pub async fn pin_backfill_manifest(
    storage: &ScopedStorage,
    backfill_id: &str,
    manifest: &AcceptedManifestRef,
) -> Result<AcceptedManifestRef> {
    let path = backfill_manifest_path(backfill_id)?;
    let bytes = arco_core::canonical_json::to_canonical_bytes(manifest)
        .map_err(|error| Error::serialization(error.to_string()))?;
    match storage
        .put_raw(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
        .await?
    {
        WriteResult::Success { .. } => Ok(manifest.clone()),
        WriteResult::PreconditionFailed { .. } => {
            let bytes = read_metadata(storage, &path).await?;
            serde_json::from_slice(&bytes).map_err(|error| {
                Error::serialization(format!("invalid backfill manifest reference: {error}"))
            })
        }
    }
}

/// Loads the immutable manifest defining a backfill's selected partitions.
///
/// # Errors
/// Refuses unreadable, corrupt, or modified references and manifest bytes.
pub async fn load_backfill_manifest(
    storage: &ScopedStorage,
    backfill_id: &str,
) -> Result<Option<ManifestSnapshot>> {
    let path = backfill_manifest_path(backfill_id)?;
    if storage.head_raw(&path).await?.is_none() {
        return Ok(None);
    }
    let bytes = read_metadata(storage, &path).await?;
    let manifest: AcceptedManifestRef = serde_json::from_slice(&bytes).map_err(|error| {
        Error::serialization(format!("invalid backfill manifest reference: {error}"))
    })?;
    if manifest.manifest_id.is_empty()
        || !manifest
            .manifest_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::configuration("invalid backfill manifest identifier"));
    }
    let bytes = read_metadata(storage, &ApiPaths::manifest_path(&manifest.manifest_id)).await?;
    if hex::encode(Sha256::digest(&bytes)) != manifest.sha256 {
        return Err(Error::configuration("backfill manifest checksum mismatch"));
    }
    Ok(Some(ManifestSnapshot::from_bytes(
        storage.tenant_id(),
        storage.workspace_id(),
        &manifest.manifest_id,
        &bytes,
    )?))
}

/// Recovers a frozen plan without consulting the current manifest.
///
/// # Errors
/// Returns an error if the plan or its bound manifest cannot be validated.
pub async fn load_frozen_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
) -> Result<Option<(AcceptedRunPlan, String)>> {
    let path = plan_path(plan_id)?;
    if storage.head_raw(&path).await?.is_none() {
        return Ok(None);
    }
    let bytes = read_metadata(storage, &path).await?;
    let sha256 = hex::encode(Sha256::digest(&bytes));
    let plan = load_accepted_run_plan(storage, run_id, plan_id, &sha256).await?;
    Ok(Some((plan, sha256)))
}

/// Persists an accepted plan before publication, recovering a concurrent winner.
///
/// # Errors
/// Returns an error if the plan cannot be stored or an existing plan is invalid.
pub async fn freeze_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
    plan: AcceptedRunPlan,
) -> Result<(AcceptedRunPlan, String)> {
    match persist_plan(storage, run_id, plan_id, &plan).await {
        Ok(sha256) => Ok((plan, sha256)),
        Err(error) => load_frozen_plan(storage, run_id, plan_id)
            .await?
            .ok_or(error),
    }
}

/// Persists accepted plan bytes before publishing their events.
///
/// # Errors
/// Returns an error if the plan cannot be validated or persisted.
pub async fn persist_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
    plan: &AcceptedRunPlan,
) -> Result<String> {
    plan.persist(storage, run_id, plan_id).await
}

/// Returns the events bound to the frozen plan for publication.
#[must_use]
pub fn publication_events(plan: &AcceptedRunPlan, sha256: &str) -> Vec<OrchestrationEvent> {
    plan.publication_events(sha256)
}

/// An asset and its canonical dependency keys from a deployed manifest.
pub struct ManifestAsset {
    /// Canonical asset key.
    pub key: String,
    /// Canonical upstream keys.
    pub upstream: Vec<String>,
    /// Whether the asset publishes an Arco-verified output.
    pub publishes_output: bool,
}

/// Builds the graph used for manifest-backed run planning.
#[must_use]
pub fn build_manifest_graph(manifest_id: &str, assets: &[ManifestAsset]) -> AssetGraph {
    let known_assets: HashSet<&str> = assets.iter().map(|asset| asset.key.as_str()).collect();
    let mut graph = AssetGraph::new();
    for asset in assets {
        let mut upstream = Vec::new();
        for key in &asset.upstream {
            if known_assets.contains(key.as_str()) {
                upstream.push(key.clone());
            } else {
                tracing::warn!(
                    asset_key = %asset.key,
                    upstream_key = %key,
                    manifest_id = %manifest_id,
                    "dropping dependency edge to unknown upstream"
                );
            }
        }
        if !asset.publishes_output {
            graph.set_computation_only(asset.key.clone());
        }
        graph.insert_asset(asset.key.clone(), upstream);
    }
    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::orchestration::{SelectionOptions, build_task_defs_for_selection};
    use arco_core::WritePrecondition;
    use arco_core::storage::MemoryBackend;
    use bytes::Bytes;

    #[tokio::test]
    async fn manifest_loading_fails_closed_and_binds_stored_bytes() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        assert!(load_deployed_manifest(&storage).await.is_err());
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(br#"{"latestManifestId":"m1"}"#),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(load_deployed_manifest(&storage).await.is_err());
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{ "latestManifestId": "m1", "deployedAt": "2025-01-01T00:00:00Z" }"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(load_deployed_manifest(&storage).await.is_err());
        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(b"{}"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(load_deployed_manifest(&storage).await.is_err());
        let bytes = br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"x"},"id":"x","publishesOutput":false}]}"#;
        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(bytes),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let snapshot = load_deployed_manifest(&storage).await.unwrap();
        assert_eq!(snapshot.manifest.sha256, hex::encode(Sha256::digest(bytes)));
        assert_eq!(
            snapshot.task_payloads["a.x"]["asset"]["publishesOutput"],
            false
        );
        let tasks = build_task_defs_for_selection(
            &snapshot.graph,
            &["a.x".into()],
            SelectionOptions::none(),
            None,
        )
        .unwrap();
        assert!(!tasks[0].requires_visible_output);
        assert!(
            load_backfill_manifest(&storage, "bf")
                .await
                .unwrap()
                .is_none()
        );
        pin_backfill_manifest(&storage, "bf", &snapshot.manifest)
            .await
            .unwrap();
        storage
            .put_raw(
                ApiPaths::manifest_latest_index_path(),
                Bytes::from_static(
                    br#"{"latestManifestId":"newer","deployedAt":"2025-01-01T00:00:00Z"}"#,
                ),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let pinned = load_backfill_manifest(&storage, "bf")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pinned.manifest.sha256, snapshot.manifest.sha256);
        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(b"modified"),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        assert!(load_backfill_manifest(&storage, "bf").await.is_err());
    }

    #[test]
    fn resolves_static_and_daily_ranges_and_rejects_unsupported_dimensions() {
        let bytes = br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"regions"},"id":"r","partitioning":{"dimensions":[{"name":"region","kind":"static","values":["west","east","central"]}]}},{"key":{"namespace":"a","name":"daily"},"id":"d","partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"day"}]}},{"key":{"namespace":"a","name":"multi"},"id":"m","partitioning":{"dimensions":[{"name":"a","kind":"static"},{"name":"b","kind":"static"}]}}]}"#;
        let snapshot = ManifestSnapshot::from_bytes("tenant", "workspace", "m1", bytes).unwrap();
        assert_eq!(
            snapshot
                .partition_range("a.regions", "central", "west")
                .unwrap(),
            vec!["region=s:Y2VudHJhbA", "region=s:ZWFzdA", "region=s:d2VzdA"]
        );
        assert_eq!(
            snapshot
                .partition_range("a.daily", "2025-01-01", "2025-01-03")
                .unwrap(),
            vec![
                "date=d:2025-01-01",
                "date=d:2025-01-02",
                "date=d:2025-01-03"
            ]
        );
        assert!(snapshot.partition_range("a.multi", "a", "z").is_err());
        assert_eq!(
            snapshot
                .validate_partition_key(&["a.regions".into()], "region=s:ZWFzdA", None)
                .unwrap(),
            "region=s:ZWFzdA"
        );
        assert!(
            snapshot
                .validate_partition_key(&["a.regions".into()], "region=s:bm9ydGg", None)
                .is_err()
        );
        assert!(
            snapshot
                .validate_partition_key(&["a.regions".into()], "date=d:2025-01-01", None)
                .is_err()
        );
        assert_eq!(
            snapshot
                .validate_partition_key(&["a.daily".into()], "date=s:MjAyNS0wMS0wMQ", None)
                .unwrap(),
            "date=d:2025-01-01"
        );
        assert!(
            snapshot
                .validate_partition_key(
                    &["a.daily".into()],
                    "date=s:MjAyNS0wMS0wMQ",
                    Some(Utc::now() - Duration::seconds(1))
                )
                .is_err()
        );
    }

    #[test]
    fn resolves_hour_month_and_year_ranges() {
        let bytes = br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"hourly"},"id":"h","partitioning":{"dimensions":[{"name":"hour","kind":"time","granularity":"hour"}]}},{"key":{"namespace":"a","name":"monthly"},"id":"m","partitioning":{"dimensions":[{"name":"month","kind":"time","granularity":"month"}]}},{"key":{"namespace":"a","name":"yearly"},"id":"y","partitioning":{"dimensions":[{"name":"year","kind":"time","granularity":"year"}]}}]}"#;
        let snapshot = ManifestSnapshot::from_bytes("tenant", "workspace", "m1", bytes).unwrap();
        assert_eq!(
            snapshot
                .partition_range("a.hourly", "2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z")
                .unwrap(),
            vec![
                "hour=t:2025-01-01T00:00:00.000000Z",
                "hour=t:2025-01-01T01:00:00.000000Z"
            ]
        );
        assert_eq!(
            snapshot
                .partition_range("a.monthly", "2025-01", "2025-02")
                .unwrap(),
            vec!["month=s:MjAyNS0wMQ", "month=s:MjAyNS0wMg"]
        );
        assert_eq!(
            snapshot
                .partition_range("a.yearly", "2024", "2025")
                .unwrap(),
            vec!["year=s:MjAyNA", "year=s:MjAyNQ"]
        );
    }

    #[test]
    fn graph_preserves_dependencies_and_output_requirement() {
        let assets = vec![
            ManifestAsset {
                key: "analytics.source".into(),
                upstream: vec![],
                publishes_output: true,
            },
            ManifestAsset {
                key: "analytics.result".into(),
                upstream: vec!["analytics.source".into(), "analytics.missing".into()],
                publishes_output: false,
            },
        ];
        let graph = build_manifest_graph("manifest", &assets);
        let tasks = build_task_defs_for_selection(
            &graph,
            &["analytics.result".into()],
            SelectionOptions {
                include_upstream: true,
                include_downstream: false,
            },
            Some("day=2025-01-01"),
        )
        .unwrap();
        assert_eq!(tasks[0].depends_on, vec!["analytics.source"]);
        assert!(!tasks[0].requires_visible_output);
        assert_eq!(tasks[1].partition_key.as_deref(), Some("day=2025-01-01"));
    }
}
