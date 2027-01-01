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
    AcceptedManifestRef, AcceptedRunPlan, decode_accepted_run_plan, plan_path, read_metadata,
    read_metadata_if_present,
};
use super::compactor::fold::BackfillRow;
use super::compactor::{FoldState, MicroCompactor};
use super::controllers::{BackfillController, PartitionResolver};
use super::events::{
    BackfillState, OrchestrationEvent, OrchestrationEventData, PartitionSelector, TaskDef,
    TriggerInfo,
};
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

/// Reads the shared legacy time-string cutoff from the process environment.
///
/// # Errors
/// Returns an error when the value is not valid UTF-8 or RFC3339.
pub fn parse_partition_time_string_cutoff() -> Result<Option<DateTime<Utc>>> {
    match std::env::var("ARCO_PARTITION_TIME_STRING_CUTOFF") {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => DateTime::parse_from_rfc3339(value.trim())
            .map(|value| Some(value.with_timezone(&Utc)))
            .map_err(|_| Error::configuration("invalid ARCO_PARTITION_TIME_STRING_CUTOFF")),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::configuration(
            "invalid ARCO_PARTITION_TIME_STRING_CUTOFF",
        )),
    }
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

#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[allow(missing_docs)]
pub struct PartitioningSpec {
    pub is_partitioned: bool,
    pub dimensions: Vec<DimensionSpec>,
}

#[allow(missing_docs)]
impl PartitioningSpec {
    pub fn from_value(value: &Value) -> Self {
        let Some(obj) = value.as_object() else {
            return Self::default();
        };

        let dimensions: Vec<DimensionSpec> = obj
            .get("dimensions")
            .and_then(|dims| dims.as_array())
            .map(|dims| dims.iter().filter_map(DimensionSpec::from_value).collect())
            .unwrap_or_default();

        let is_partitioned_value = obj
            .get("is_partitioned")
            .or_else(|| obj.get("isPartitioned"))
            .and_then(Value::as_bool);
        let is_partitioned = if is_partitioned_value == Some(false) && !dimensions.is_empty() {
            let dimension_names = dimensions
                .iter()
                .map(|dim| dim.name.clone())
                .collect::<Vec<_>>();
            tracing::warn!(
                dimensions = ?dimension_names,
                "manifest partitioning marked unpartitioned despite dimensions; treating as partitioned"
            );
            true
        } else {
            is_partitioned_value.unwrap_or(!dimensions.is_empty())
        };

        Self {
            is_partitioned,
            dimensions,
        }
    }

    #[must_use]
    pub fn matches(&self, other: &Self) -> bool {
        if self.is_partitioned != other.is_partitioned {
            return false;
        }
        if !self.is_partitioned {
            return true;
        }
        partitioning_signature(self) == partitioning_signature(other)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct DimensionSignature {
    kind: String,
    granularity: Option<String>,
    values: Option<BTreeSet<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(missing_docs)]
pub struct DimensionSpec {
    pub name: String,
    pub kind: String,
    pub granularity: Option<String>,
    pub values: Option<Vec<String>>,
}

impl DimensionSpec {
    fn from_value(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        let name = obj.get("name")?.as_str()?.to_string();
        let kind = obj.get("kind")?.as_str()?.to_string();
        let granularity = obj
            .get("granularity")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        let values = obj
            .get("values")
            .and_then(|value| value.as_array())
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            });

        Some(Self {
            name,
            kind,
            granularity,
            values,
        })
    }

    fn signature(&self) -> DimensionSignature {
        let values = self
            .values
            .as_ref()
            .filter(|values| !values.is_empty())
            .map(|values| values.iter().cloned().collect::<BTreeSet<_>>());

        DimensionSignature {
            kind: self.kind.clone(),
            granularity: self.granularity.clone(),
            values,
        }
    }
}

fn partitioning_signature(spec: &PartitioningSpec) -> BTreeMap<String, DimensionSignature> {
    spec.dimensions
        .iter()
        .map(|dim| (dim.name.clone(), dim.signature()))
        .collect()
}

/// The selected asset and dimension from a range or filter backfill's immutable manifest.
pub struct BackfillPartitionPin {
    asset: String,
    name: String,
    kind: String,
    granularity: Option<String>,
}

// A range has exactly one dimension. Static value membership is checked for each key.
fn range_dimension(declaration: &Value) -> Option<(&str, &str, Option<&str>)> {
    let [dimension] = declaration.get("dimensions")?.as_array()?.as_slice() else {
        return None;
    };
    Some((
        dimension.get("name")?.as_str()?,
        dimension.get("kind")?.as_str()?,
        dimension.get("granularity").and_then(Value::as_str),
    ))
}

impl BackfillPartitionPin {
    /// Checks structural incompatibilities before planning a key. Static values are checked per key.
    ///
    /// # Errors
    /// Returns the manifest rejection reason for the backfill.
    pub fn check(&self, deployed: &ManifestSnapshot) -> std::result::Result<(), PartitionKeyError> {
        let declaration = deployed.partitioning.get(&self.asset).ok_or_else(|| {
            PartitionKeyError::new(
                "AssetNotInManifest",
                format!("asset {} is absent from the deployed manifest", self.asset),
            )
        })?;
        let reason = match range_dimension(declaration) {
            Some((name, kind, granularity)) if name == self.name => {
                match (self.kind.as_str(), kind) {
                    ("time", "time")
                        if self.granularity.as_deref().unwrap_or("day")
                            != granularity.unwrap_or("day") =>
                    {
                        "GranularityMismatch"
                    }
                    ("static", "time") => return Ok(()),
                    (before, after) if before == after => return Ok(()),
                    _ => "PartitionValueTypeMismatch",
                }
            }
            _ => "DimensionMismatch",
        };
        Err(PartitionKeyError::new(
            reason,
            format!(
                "deployed partitioning for {} differs from the pinned backfill",
                self.asset
            ),
        ))
    }
}

/// A partition validation failure shared by API and automation acceptance.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct PartitionKeyError {
    /// Stable machine-readable reason.
    pub reason: &'static str,
    /// Human-readable explanation.
    pub message: String,
}

impl PartitionKeyError {
    fn new(reason: &'static str, message: impl Into<String>) -> Self {
        Self {
            reason,
            message: message.into(),
        }
    }
    /// Reserves the single structural manifest rejection for a pinned backfill.
    ///
    /// # Errors
    /// Returns a storage or integrity error if the rejection cannot be reserved.
    pub async fn freeze_backfill_rejection(
        &self,
        storage: &ScopedStorage,
        backfill: &BackfillRow,
    ) -> Result<OrchestrationEvent> {
        let event = OrchestrationEvent::new(
            &backfill.tenant_id,
            &backfill.workspace_id,
            OrchestrationEventData::BackfillPlanningFailed {
                backfill_id: backfill.backfill_id.clone(),
                reason: format!("manifest_rejected/{}: {}", self.reason, self.message),
            },
        );
        freeze_rejection(storage, &event).await
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("InvalidPartitionKey", message)
    }
}

/// Normalizes a key according to the deployed partition definition.
///
/// # Errors
/// Returns a typed error if the key does not satisfy the definition.
pub fn normalize_partition_key<S: std::hash::BuildHasher>(
    raw_dimensions: &HashMap<String, ScalarValue, S>,
    partitioning: &PartitioningSpec,
    cutoff: Option<DateTime<Utc>>,
    evaluation_time: DateTime<Utc>,
) -> std::result::Result<(PartitionKey, bool), PartitionKeyError> {
    let provided_keys: HashSet<&str> = raw_dimensions.keys().map(String::as_str).collect();
    let expected_keys: HashSet<&str> = partitioning
        .dimensions
        .iter()
        .map(|dim| dim.name.as_str())
        .collect();

    if partitioning.is_partitioned && provided_keys != expected_keys {
        let expected = partitioning
            .dimensions
            .iter()
            .map(|dim| dim.name.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join(", ");
        let provided = provided_keys
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join(", ");
        return Err(PartitionKeyError::new(
            "DimensionMismatch",
            format!(
                "partitionKey dimensions must match manifest dimensions: expected [{expected}], got [{provided}]"
            ),
        ));
    }

    let cutoff_active = cutoff.is_some_and(|cutoff| evaluation_time >= cutoff);
    let mut normalized = PartitionKey::new();
    let mut normalized_time_string = false;

    for dim in &partitioning.dimensions {
        let Some(value) = raw_dimensions.get(&dim.name) else {
            continue;
        };

        let (normalized_value, did_normalize) = match dim.kind.as_str() {
            "time" => normalize_time_dimension_value(dim, value, cutoff_active)?,
            "static" => normalize_static_dimension_value(dim, value)?,
            "tenant" => normalize_tenant_dimension_value(dim, value)?,
            _ => {
                return Err(PartitionKeyError::new(
                    "UnsupportedKind",
                    format!(
                        "unsupported partition dimension kind '{}' for '{}'",
                        dim.kind, dim.name
                    ),
                ));
            }
        };

        if did_normalize {
            normalized_time_string = true;
        }

        normalized.insert(dim.name.clone(), normalized_value);
    }

    Ok((normalized, normalized_time_string))
}

fn normalize_time_dimension_value(
    dim: &DimensionSpec,
    value: &ScalarValue,
    cutoff_active: bool,
) -> std::result::Result<(ScalarValue, bool), PartitionKeyError> {
    match value {
        ScalarValue::Date(date) => {
            match dim.granularity.as_deref() {
                Some("month" | "year") => {
                    let date_value = NaiveDate::parse_from_str(date, "%Y-%m-%d")
                        .map_err(|_| PartitionKeyError::invalid("invalid time partition date"))?;
                    if date_value.day() != 1
                        || (dim.granularity.as_deref() == Some("year") && date_value.month() != 1)
                    {
                        return Err(PartitionKeyError::new(
                            "GranularityMismatch",
                            "time partition must be aligned to the window start",
                        ));
                    }
                }
                _ => enforce_time_granularity(dim, "day")?,
            }
            Ok((ScalarValue::Date(date.clone()), false))
        }
        ScalarValue::Timestamp(timestamp) => {
            enforce_time_granularity(dim, "hour")?;

            if dim.granularity.as_deref() == Some("hour") {
                // Hour-partitioned dimensions must be aligned to the hour.
                let parsed = DateTime::parse_from_rfc3339(timestamp).map_err(|_| {
                    PartitionKeyError::invalid(format!(
                        "time dimension '{}' must use canonical UTC timestamp",
                        dim.name
                    ))
                })?;
                let utc = parsed.with_timezone(&Utc);
                if utc.minute() != 0 || utc.second() != 0 || utc.nanosecond() != 0 {
                    return Err(PartitionKeyError::invalid(format!(
                        "time dimension '{}' must be aligned to the hour",
                        dim.name
                    )));
                }
            }

            Ok((ScalarValue::Timestamp(timestamp.clone()), false))
        }
        ScalarValue::String(raw) => {
            if cutoff_active {
                return Err(PartitionKeyError::new(
                    "TimeStringAfterCutoff",
                    format!(
                        "time partition values must use d:/t: tags for '{}'",
                        dim.name
                    ),
                ));
            }

            let normalized = match dim.granularity.as_deref() {
                Some("day") => {
                    let parsed = parse_date(raw).ok_or_else(|| {
                        PartitionKeyError::invalid(format!(
                            "time dimension '{}' expects YYYY-MM-DD",
                            dim.name
                        ))
                    })?;
                    ScalarValue::Date(parsed)
                }
                Some("hour") => {
                    let parsed = parse_rfc3339_timestamp(raw, true).ok_or_else(|| {
                        PartitionKeyError::invalid(format!(
                            "time dimension '{}' expects RFC3339 timestamp",
                            dim.name
                        ))
                    })?;
                    ScalarValue::Timestamp(parsed)
                }
                Some(granularity) => {
                    return Err(PartitionKeyError::invalid(format!(
                        "unsupported time granularity '{}' for '{}'",
                        granularity, dim.name
                    )));
                }
                None => {
                    if let Some(parsed) = parse_date(raw) {
                        ScalarValue::Date(parsed)
                    } else if let Some(parsed) = parse_rfc3339_timestamp(raw, false) {
                        ScalarValue::Timestamp(parsed)
                    } else {
                        return Err(PartitionKeyError::invalid(format!(
                            "time dimension '{}' expects YYYY-MM-DD or RFC3339 timestamp",
                            dim.name
                        )));
                    }
                }
            };

            tracing::warn!(
                dimension = %dim.name,
                value = %raw,
                "normalized time partition string to tagged value"
            );

            Ok((normalized, true))
        }
        _ => Err(PartitionKeyError::new(
            "PartitionValueTypeMismatch",
            format!("time dimension '{}' must use d:/t: or s: value", dim.name),
        )),
    }
}

fn normalize_static_dimension_value(
    dim: &DimensionSpec,
    value: &ScalarValue,
) -> std::result::Result<(ScalarValue, bool), PartitionKeyError> {
    let ScalarValue::String(raw) = value else {
        return Err(PartitionKeyError::new(
            "PartitionValueTypeMismatch",
            format!("dimension '{}' must use string values", dim.name),
        ));
    };

    if let Some(values) = dim.values.as_ref().filter(|values| !values.is_empty())
        && !values.contains(raw)
    {
        return Err(PartitionKeyError::new(
            "ValueNotAllowed",
            format!("dimension '{}' value '{}' is not allowed", dim.name, raw),
        ));
    }

    Ok((ScalarValue::String(raw.clone()), false))
}

fn normalize_tenant_dimension_value(
    dim: &DimensionSpec,
    value: &ScalarValue,
) -> std::result::Result<(ScalarValue, bool), PartitionKeyError> {
    let ScalarValue::String(raw) = value else {
        return Err(PartitionKeyError::new(
            "PartitionValueTypeMismatch",
            format!("dimension '{}' must use string values", dim.name),
        ));
    };

    Ok((ScalarValue::String(raw.clone()), false))
}

fn enforce_time_granularity(
    dim: &DimensionSpec,
    expected: &str,
) -> std::result::Result<(), PartitionKeyError> {
    match dim.granularity.as_deref() {
        Some(granularity) if granularity == expected => Ok(()),
        Some(_granularity) => Err(PartitionKeyError::new(
            "GranularityMismatch",
            format!(
                "time dimension '{}' expects {} granularity",
                dim.name, expected
            ),
        )),
        None => Ok(()),
    }
}

fn parse_date(value: &str) -> Option<String> {
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .map(|date| date.format("%Y-%m-%d").to_string())
}

fn parse_rfc3339_timestamp(value: &str, require_hour_boundary: bool) -> Option<String> {
    let parsed = DateTime::parse_from_rfc3339(value).ok()?;
    let utc = parsed.with_timezone(&Utc);

    if require_hour_boundary && (utc.minute() != 0 || utc.second() != 0 || utc.nanosecond() != 0) {
        return None;
    }

    Some(utc.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
}

/// Scopes a run's selected partition key to one planned asset.
///
/// The key applies only to a partitioned asset whose declaration accepts it
/// through [`normalize_partition_key`]; the task then carries the normalized
/// key. An unpartitioned asset is planned without a key.
///
/// # Errors
/// Rejects a key that a partitioned asset's declaration does not accept.
pub fn scope_partition_key(
    partitioning: &PartitioningSpec,
    key: &PartitionKey,
    cutoff: Option<DateTime<Utc>>,
    evaluation_time: DateTime<Utc>,
) -> std::result::Result<Option<String>, PartitionKeyError> {
    if !partitioning.is_partitioned {
        return Ok(None);
    }
    let dimensions: HashMap<_, _> = key
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    let (normalized, _) =
        normalize_partition_key(&dimensions, partitioning, cutoff, evaluation_time)?;
    if normalized.is_empty() {
        return Err(PartitionKeyError::invalid(
            "partitioned asset declares no partition dimensions",
        ));
    }
    Ok(Some(normalized.canonical_string()))
}

/// A run selection that cannot be lowered to manifest-backed tasks.
#[derive(Debug, Clone, thiserror::Error)]
pub enum TaskPlanError {
    /// The selection names an invalid asset key.
    #[error("{0}")]
    Selection(String),
    /// A planned asset does not accept the selected partition key.
    #[error(transparent)]
    Partition(#[from] PartitionKeyError),
}

/// Plans one run's tasks against a manifest graph and its partition declarations.
///
/// This is the shared planner for manual runs and automation. The selection
/// closure comes from [`build_task_defs_for_selection`]. A selected partition
/// key is then scoped to each task with [`scope_partition_key`]: unpartitioned
/// assets, including unpartitioned upstreams and downstreams pulled in by the
/// selection options, run unpartitioned, and every partitioned asset in the
/// plan must accept the key.
///
/// # Errors
/// Rejects an invalid selection, or a key that a planned partitioned asset
/// does not accept.
pub fn plan_manifest_tasks(
    graph: &AssetGraph,
    partitioning: &BTreeMap<String, Value>,
    roots: &[String],
    options: SelectionOptions,
    partition_key: Option<&str>,
    cutoff: Option<DateTime<Utc>>,
    evaluation_time: DateTime<Utc>,
) -> std::result::Result<Vec<TaskDef>, TaskPlanError> {
    let mut tasks = build_task_defs_for_selection(graph, roots, options, None)
        .map_err(TaskPlanError::Selection)?;
    let Some(raw) = partition_key else {
        return Ok(tasks);
    };
    let key = PartitionKey::parse(raw)
        .map_err(|error| PartitionKeyError::invalid(format!("invalid partition key: {error}")))?;
    for task in &mut tasks {
        let asset = task.asset_key.as_deref().unwrap_or(task.key.as_str());
        let spec = partitioning.get(asset).ok_or_else(|| {
            PartitionKeyError::new(
                "AssetNotInManifest",
                format!("planned asset {asset} has no partition declaration"),
            )
        })?;
        task.partition_key = scope_partition_key(
            &PartitioningSpec::from_value(spec),
            &key,
            cutoff,
            evaluation_time,
        )
        .map_err(|error| {
            PartitionKeyError::new(
                error.reason,
                format!(
                    "selected partition key does not apply to planned asset {asset}: {}",
                    error.message
                ),
            )
        })?;
    }
    Ok(tasks)
}

/// Returns the partition declaration frozen in one accepted task payload.
///
/// Manifest-backed payloads freeze the asset declaration, whose
/// `partitioning` is `null` for an unpartitioned asset. `None` means the
/// payload froze no declaration at all.
#[must_use]
pub fn frozen_task_partitioning(payload: &Value) -> Option<&Value> {
    payload.get("asset")?.get("partitioning")
}

/// Validates one partition key that a rerun inherits from its parent.
///
/// An unpartitioned asset runs without a key. For a partitioned asset the
/// inherited key must be canonical and accepted by [`normalize_partition_key`]
/// with every dimension, type and value check. Only the legacy time-string
/// encoding cutoff is relaxed: a key accepted with a time string before the
/// cutoff remains valid. The task keeps the key's accepted spelling.
///
/// # Errors
/// Rejects a key the asset's frozen declaration does not accept.
pub fn scope_inherited_partition_key(
    partitioning: &PartitioningSpec,
    inherited: &str,
    evaluation_time: DateTime<Utc>,
) -> std::result::Result<Option<String>, PartitionKeyError> {
    if !partitioning.is_partitioned {
        return Ok(None);
    }
    let key = PartitionKey::parse(inherited).map_err(|error| {
        PartitionKeyError::invalid(format!("invalid inherited partition key: {error}"))
    })?;
    if key.canonical_string() != inherited {
        return Err(PartitionKeyError::new(
            "NonCanonicalPartitionKey",
            "inherited partition key is not canonical",
        ));
    }
    scope_partition_key(partitioning, &key, None, evaluation_time)?;
    Ok(Some(inherited.to_string()))
}

/// Validates the partition keys a rerun inherits from its parent's frozen plan.
///
/// A rerun keeps its parent's frozen graph and each task's accepted key, but
/// a new plan never carries a key its asset does not accept. Each key is
/// checked with [`scope_inherited_partition_key`] against the task's frozen
/// declaration in `declarations` (keyed by task key): an unpartitioned asset
/// runs without a key, and a partitioned asset must accept the inherited key.
/// A keyed task without a frozen declaration is rejected rather than run on
/// an unchecked key.
///
/// # Errors
/// Rejects an inherited key that is invalid for its task, or a keyed task
/// whose declaration is unavailable.
pub fn scope_inherited_partition_keys(
    tasks: &mut [TaskDef],
    declarations: &BTreeMap<String, Value>,
    evaluation_time: DateTime<Utc>,
) -> std::result::Result<(), PartitionKeyError> {
    for task in tasks {
        let Some(inherited) = task.partition_key.as_deref() else {
            continue;
        };
        let declaration = declarations.get(&task.key).ok_or_else(|| {
            PartitionKeyError::new(
                "FrozenDeclarationMissing",
                format!(
                    "task {} inherits a partition key, but its frozen partition declaration \
                     is unavailable; start a new run instead",
                    task.key
                ),
            )
        })?;
        task.partition_key = scope_inherited_partition_key(
            &PartitioningSpec::from_value(declaration),
            inherited,
            evaluation_time,
        )
        .map_err(|error| {
            PartitionKeyError::new(
                error.reason,
                format!(
                    "inherited partition key does not apply to task {}: {}",
                    task.key, error.message
                ),
            )
        })?;
    }
    Ok(())
}

/// Collects the frozen partition declarations of a rerun's tasks.
///
/// Each declaration comes from the task's payload in the parent's accepted
/// plan. A keyed task whose payload froze no declaration recovers it from the
/// parent plan's frozen manifest when that manifest is still stored. A task
/// whose declaration cannot be recovered has no entry.
///
/// # Errors
/// Fails on a storage error, or on a frozen manifest that no longer matches
/// the checksum its plan bound.
pub async fn rerun_partition_declarations(
    storage: &ScopedStorage,
    parent: Option<&AcceptedRunPlan>,
    tasks: &[TaskDef],
) -> Result<BTreeMap<String, Value>> {
    let mut declarations = BTreeMap::new();
    let mut unresolved = Vec::new();
    for task in tasks {
        let frozen = parent
            .and_then(|plan| plan.task_payloads.get(&task.key))
            .and_then(frozen_task_partitioning);
        if let Some(declaration) = frozen {
            declarations.insert(task.key.clone(), declaration.clone());
        } else if task.partition_key.is_some() {
            unresolved.push(task);
        }
    }
    let Some(manifest) = parent.and_then(|plan| plan.manifest.as_ref()) else {
        return Ok(declarations);
    };
    if unresolved.is_empty() {
        return Ok(declarations);
    }
    let Some(snapshot) = load_accepted_manifest(storage, manifest).await? else {
        return Ok(declarations);
    };
    for task in unresolved {
        let asset = task.asset_key.as_deref().unwrap_or(task.key.as_str());
        if let Some(declaration) = snapshot.partitioning.get(asset) {
            declarations.insert(task.key.clone(), declaration.clone());
        }
    }
    Ok(declarations)
}

/// Loads the manifest an accepted plan froze, verified against its checksum.
///
/// Returns `None` when the manifest object no longer exists.
///
/// # Errors
/// Fails on a storage error, an invalid identifier, or bytes that no longer
/// match the frozen checksum.
pub async fn load_accepted_manifest(
    storage: &ScopedStorage,
    manifest: &AcceptedManifestRef,
) -> Result<Option<ManifestSnapshot>> {
    if manifest.manifest_id.is_empty()
        || !manifest
            .manifest_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::configuration("invalid accepted manifest identifier"));
    }
    let path = ApiPaths::manifest_path(&manifest.manifest_id);
    let Some(bytes) = read_metadata_if_present(storage, &path).await? else {
        return Ok(None);
    };
    if hex::encode(Sha256::digest(&bytes)) != manifest.sha256 {
        return Err(Error::configuration("accepted manifest checksum mismatch"));
    }
    Ok(Some(ManifestSnapshot::from_bytes(
        storage.tenant_id(),
        storage.workspace_id(),
        &manifest.manifest_id,
        &bytes,
    )?))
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
    /// Time at which the request was evaluated.
    pub evaluation_time: DateTime<Utc>,
}

/// Constructs the immutable execution intent for an automation request.
///
/// # Errors
/// Rejects unknown assets, incompatible partitions, and missing execution declarations.
pub fn plan_automation(
    snapshot: &ManifestSnapshot,
    request: AutomationPlanRequest<'_>,
) -> Result<AcceptedRunPlan> {
    let roots = request
        .selection
        .iter()
        .map(|root| {
            canonicalize_asset_key(root).map_err(|message| Error::AutomationRejected {
                reason: "InvalidAssetKey",
                message,
            })
        })
        .collect::<Result<BTreeSet<_>>>()?
        .into_iter()
        .collect::<Vec<_>>();
    if roots.is_empty()
        || roots
            .iter()
            .any(|root| !snapshot.task_payloads.contains_key(root))
    {
        return Err(Error::AutomationRejected {
            reason: "AssetNotInManifest",
            message: "automation selection contains no assets or an unknown asset".into(),
        });
    }
    let partition = match request.partitions {
        None | Some([]) => None,
        Some([key]) => Some(snapshot.validate_partition_key(
            &roots,
            key,
            request.partition_time_string_cutoff,
            request.evaluation_time,
        )?),
        Some(_) => {
            return Err(Error::AutomationRejected {
                reason: "MultiplePartitions",
                message: "automation run requires at most one partition key".into(),
            });
        }
    };
    let tasks = snapshot
        .plan_tasks(
            &roots,
            SelectionOptions {
                include_upstream: false,
                include_downstream: false,
            },
            partition.as_deref(),
            request.partition_time_string_cutoff,
            request.evaluation_time,
        )
        .map_err(|error| match error {
            TaskPlanError::Selection(message) => Error::AutomationRejected {
                reason: "InvalidSelection",
                message,
            },
            TaskPlanError::Partition(error) => Error::PartitionKey(error),
        })?;
    let task_payloads = tasks
        .iter()
        .map(|task| {
            snapshot
                .task_payloads
                .get(&task.key)
                .cloned()
                .map(|payload| (task.key.clone(), payload))
                .ok_or_else(|| Error::AutomationIntegrity {
                    reason: "MissingTaskDeclaration",
                    message: "planned task has no manifest declaration".into(),
                })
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
            code_version: Some(snapshot.code_version_id.clone()),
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
        manifest: Some(snapshot.manifest.clone()),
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

    /// Reads the single dimension whose values were used to expand the pinned selector.
    ///
    /// # Errors
    /// Rejects a missing asset or a selector without exactly one dimension.
    pub fn backfill_partition_pin(
        &self,
        backfill: &BackfillRow,
    ) -> std::result::Result<BackfillPartitionPin, PartitionKeyError> {
        let [asset] = backfill.asset_selection.as_slice() else {
            return Err(PartitionKeyError::new(
                "InvalidSelection",
                "a pinned range requires one asset",
            ));
        };
        let asset = canonicalize_asset_key(asset)
            .map_err(|message| PartitionKeyError::new("InvalidAssetKey", message))?;
        let (name, kind, granularity) = self
            .partitioning
            .get(&asset)
            .and_then(range_dimension)
            .ok_or_else(|| {
                PartitionKeyError::new(
                    "DimensionMismatch",
                    format!("pinned asset {asset} must have one partition dimension"),
                )
            })?;
        Ok(BackfillPartitionPin {
            asset,
            name: name.into(),
            kind: kind.into(),
            granularity: granularity.map(str::to_owned),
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
                    match granularity {
                        "day" | "month" | "year" => (),
                        _ => {
                            return Err(Error::configuration(format!(
                                "unsupported time granularity: {granularity}"
                            )));
                        }
                    }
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
                        let value = current.format("%Y-%m-%d").to_string();
                        values.push(ScalarValue::Date(value));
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
        evaluation_time: DateTime<Utc>,
    ) -> std::result::Result<String, PartitionKeyError> {
        if raw.len() > 1024 {
            return Err(PartitionKeyError::new(
                "TooLong",
                "partition key exceeds 1024 bytes",
            ));
        }
        let key = PartitionKey::parse(raw).map_err(|error| {
            PartitionKeyError::invalid(format!("invalid partition key: {error}"))
        })?;
        if key.is_empty() || key.canonical_string() != raw {
            return Err(PartitionKeyError::new(
                "NonCanonicalPartitionKey",
                "partition key must be nonempty and canonical",
            ));
        }
        let dimensions: HashMap<_, _> = key
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let mut signature: Option<PartitioningSpec> = None;
        let mut normalized = None;
        for root in roots {
            let spec = self.partitioning.get(root).ok_or_else(|| {
                PartitionKeyError::new("AssetNotInManifest", "unknown partitioned asset")
            })?;
            let spec = PartitioningSpec::from_value(spec);
            if !spec.is_partitioned {
                return Err(PartitionKeyError::new(
                    "PartitionedAssetChanged",
                    "partition key provided for unpartitioned asset",
                ));
            }
            if signature
                .as_ref()
                .is_some_and(|other| !other.matches(&spec))
            {
                return Err(PartitionKeyError::new(
                    "RootsPartitioningDiffer",
                    "partitioned root assets must share identical partitioning",
                ));
            }
            normalized = Some(
                normalize_partition_key(&dimensions, &spec, cutoff, evaluation_time)?
                    .0
                    .canonical_string(),
            );
            signature = Some(spec);
        }
        normalized
            .ok_or_else(|| PartitionKeyError::invalid("partitioned run has no selected roots"))
    }

    /// Plans one run's tasks against this snapshot; see [`plan_manifest_tasks`].
    ///
    /// # Errors
    /// Rejects an invalid selection, or a key that a planned partitioned asset
    /// does not accept.
    pub fn plan_tasks(
        &self,
        roots: &[String],
        options: SelectionOptions,
        partition_key: Option<&str>,
        cutoff: Option<DateTime<Utc>>,
        evaluation_time: DateTime<Utc>,
    ) -> std::result::Result<Vec<TaskDef>, TaskPlanError> {
        plan_manifest_tasks(
            &self.graph,
            &self.partitioning,
            roots,
            options,
            partition_key,
            cutoff,
            evaluation_time,
        )
    }
}

/// Reserves one durable identity for a rejected automation decision.
///
/// # Errors
/// Returns an error when the reservation cannot be written or verified.
pub async fn freeze_rejection(
    storage: &ScopedStorage,
    event: &OrchestrationEvent,
) -> Result<OrchestrationEvent> {
    let digest = hex::encode(Sha256::digest(event.idempotency_key.as_bytes()));
    let path = format!("automation_rejections/{digest}.json");
    let bytes =
        serde_json::to_vec(event).map_err(|error| Error::serialization(error.to_string()))?;
    match storage
        .put_raw(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
        .await?
    {
        WriteResult::Success { .. } => Ok(event.clone()),
        WriteResult::PreconditionFailed { .. } => {
            let bytes = read_metadata(storage, &path).await?;
            let winner: OrchestrationEvent = serde_json::from_slice(&bytes)
                .map_err(|error| Error::serialization(error.to_string()))?;
            if winner.idempotency_key != event.idempotency_key
                || winner.tenant_id != event.tenant_id
                || winner.workspace_id != event.workspace_id
                || !matches!(
                    winner.data,
                    OrchestrationEventData::RunRequestRejected { .. }
                        | OrchestrationEventData::BackfillLegacyRejected { .. }
                        | OrchestrationEventData::BackfillPlanningFailed { .. }
                )
            {
                return Err(Error::configuration(
                    "rejection reservation identity mismatch",
                ));
            }
            Ok(winner)
        }
    }
}

/// Records rejection metrics after the associated events are durably published.
///
/// A rejection reservation can win while a fenced admission loses its append. The
/// counter therefore represents published decisions, using the first reserved
/// reason if competing activations chose different stale reasons.
pub fn record_published_rejections(events: &[OrchestrationEvent]) {
    for event in events {
        let OrchestrationEventData::RunRequestRejected {
            run_key, reason, ..
        } = &event.data
        else {
            continue;
        };
        let controller = if run_key.starts_with("sched:") {
            "schedule"
        } else if run_key.starts_with("backfill:") {
            "backfill"
        } else {
            "sensor_or_other"
        };
        let reason_code = match reason.as_str() {
            "AssetNotInManifest" => "AssetNotInManifest",
            "InvalidAssetKey" => "InvalidAssetKey",
            "MultiplePartitions" => "MultiplePartitions",
            "InvalidSelection" => "InvalidSelection",
            "OrphanedRunRequested" => "OrphanedRunRequested",
            "FrozenPlanCorrupt" => "FrozenPlanCorrupt",
            "FrozenPlanMismatch" => "FrozenPlanMismatch",
            "FrozenPlanMissing" => "FrozenPlanMissing",
            "InvalidPartitionKey" => "InvalidPartitionKey",
            "NonCanonicalPartitionKey" => "NonCanonicalPartitionKey",
            "DimensionMismatch" => "DimensionMismatch",
            "TimeStringAfterCutoff" => "TimeStringAfterCutoff",
            "ValueNotAllowed" => "ValueNotAllowed",
            "MissingTaskDeclaration" => "MissingTaskDeclaration",
            "PartitionedAssetChanged" => "PartitionedAssetChanged",
            "PartitionValueTypeMismatch" => "PartitionValueTypeMismatch",
            "RootsPartitioningDiffer" => "RootsPartitioningDiffer",
            "GranularityMismatch" => "GranularityMismatch",
            "UnsupportedKind" => "UnsupportedKind",
            "legacy_shape_unsupported" => "legacy_shape_unsupported",
            _ => "Other",
        };
        let kind = if matches!(
            reason.as_str(),
            "FrozenPlanCorrupt"
                | "FrozenPlanMismatch"
                | "FrozenPlanMissing"
                | "MissingTaskDeclaration"
        ) {
            "integrity"
        } else {
            "rejected"
        };
        metrics::counter!(crate::metrics::names::RUN_REQUESTS_REJECTED_TOTAL,
            "reason" => reason_code, "controller" => controller, "kind" => kind)
        .increment(1);
    }
}

/// Classifies backfills that cannot be safely planned after the upgrade.
#[must_use]
pub fn legacy_backfill_shape(
    backfill: &BackfillRow,
    state: &FoldState,
    pin_present: bool,
) -> Option<&'static str> {
    match &backfill.partition_selector {
        PartitionSelector::Range { .. } if !pin_present => return Some("unpinned_range"),
        PartitionSelector::Filter { .. } if !pin_present => return Some("unpinned_filter"),
        PartitionSelector::Explicit { partition_keys } => {
            for raw in partition_keys {
                let canonical = PartitionKey::parse(raw)
                    .ok()
                    .is_some_and(|key| !key.is_empty() && key.canonical_string() == *raw);
                if !canonical {
                    return Some("noncanonical_explicit_keys");
                }
            }
        }
        _ => {}
    }
    if let Some(chunk) = state.backfill_chunks.values().find(|chunk| {
        chunk.backfill_id == backfill.backfill_id && !chunk.is_partitioned_run_format()
    }) {
        if state
            .run_key_index
            .get(&chunk.run_key)
            .is_some_and(|index| state.runs.contains_key(&index.run_id))
            || state.runs.values().any(|run| {
                chunk.run_id.as_deref() == Some(run.run_id.as_str())
                    || run.run_key.as_deref() == Some(chunk.run_key.as_str())
            })
        {
            return Some("legacy_chunk_started");
        }
        return Some(if chunk.partition_keys.len() == 1 {
            "legacy_chunk_unstarted_single"
        } else {
            "legacy_chunk_unstarted_multi"
        });
    }
    None
}

/// Manifest-backed resolver for one backfill activation.
#[derive(Debug)]
pub struct ProjectionPartitionResolver {
    ranges: HashMap<(String, String, String), Vec<String>>,
}

impl PartitionResolver for ProjectionPartitionResolver {
    fn count_range(&self, asset_key: &str, start: &str, end: &str) -> u32 {
        self.ranges
            .get(&(asset_key.to_string(), start.to_string(), end.to_string()))
            .and_then(|keys| u32::try_from(keys.len()).ok())
            .unwrap_or(0)
    }

    fn list_range_chunk(
        &self,
        asset_key: &str,
        start: &str,
        end: &str,
        offset: u32,
        limit: u32,
    ) -> Vec<String> {
        self.ranges
            .get(&(asset_key.to_string(), start.to_string(), end.to_string()))
            .map_or_else(Vec::new, |keys| {
                keys.iter()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .cloned()
                    .collect()
            })
    }
}

/// Classifies partition resolution failures without treating outages as bad inputs.
#[derive(Debug, thiserror::Error)]
pub enum PartitionResolutionError {
    /// Storage or another unclassified failure; retry the activation.
    #[error("{0}")]
    Global(#[from] Error),
    /// A selector cannot be resolved from its pinned manifest.
    #[error("{message}")]
    Rejected {
        /// Stable reason code.
        reason: &'static str,
        /// Human-readable explanation.
        message: String,
    },
}

impl ProjectionPartitionResolver {
    /// Resolves one backfill using the manifest already loaded for its activation.
    ///
    /// # Errors
    /// Returns an error if the selector cannot be resolved from its pin.
    pub fn for_backfill(
        backfill: &BackfillRow,
        pin: Option<&ManifestSnapshot>,
    ) -> std::result::Result<Self, PartitionResolutionError> {
        let (start, end) = match &backfill.partition_selector {
            PartitionSelector::Explicit { .. } => {
                return Ok(Self {
                    ranges: HashMap::new(),
                });
            }
            PartitionSelector::Range { start, end } => (start.as_str(), end.as_str()),
            PartitionSelector::Filter { filters } => BackfillController::filter_start_end(filters)
                .ok_or_else(|| PartitionResolutionError::Rejected {
                    reason: "UnsupportedFilter",
                    message: "unsupported backfill filter selector".into(),
                })?,
        };
        let [asset] = backfill.asset_selection.as_slice() else {
            return Err(PartitionResolutionError::Rejected {
                reason: "MultiAssetBackfill",
                message: "range backfill requires exactly one asset".into(),
            });
        };
        let snapshot = pin.ok_or_else(|| PartitionResolutionError::Rejected {
            reason: "UnpinnedManifest",
            message: "backfill manifest reference is missing; recreate the backfill".into(),
        })?;
        let keys = snapshot
            .partition_range(asset, start, end)
            .map_err(|error| match error {
                Error::Configuration { message } => PartitionResolutionError::Rejected {
                    reason: "InvalidPartitionRange",
                    message,
                },
                other => PartitionResolutionError::Global(other),
            })?;
        if keys.is_empty() {
            return Err(PartitionResolutionError::Rejected {
                reason: "EmptyPartitionRange",
                message: "backfill range resolves to zero partitions".into(),
            });
        }
        Ok(Self {
            ranges: HashMap::from([((asset.clone(), start.to_string(), end.to_string()), keys)]),
        })
    }
}

/// Loads the partition ranges pinned by the supplied backfills.
///
/// # Errors
/// Returns an error if a pinned manifest or selector is invalid or unavailable.
pub async fn partition_resolver<S: std::hash::BuildHasher + Sync>(
    storage: &ScopedStorage,
    backfills: &HashMap<String, BackfillRow, S>,
) -> std::result::Result<ProjectionPartitionResolver, PartitionResolutionError> {
    let mut ranges = HashMap::new();
    for backfill in backfills.values().filter(|backfill| {
        backfill.state == BackfillState::Running
            && !matches!(
                backfill.partition_selector,
                PartitionSelector::Explicit { .. }
            )
    }) {
        let pin = load_backfill_manifest(storage, &backfill.backfill_id).await?;
        ranges.extend(ProjectionPartitionResolver::for_backfill(backfill, pin.as_ref())?.ranges);
    }
    Ok(ProjectionPartitionResolver { ranges })
}

/// Reads the current deployed manifest, without falling back on storage failures.
///
/// # Errors
/// Returns an error if the index or manifest is absent, unreadable, invalid, or cross-scope.
pub async fn load_deployed_manifest(storage: &ScopedStorage) -> Result<ManifestSnapshot> {
    let index = read_deployed_metadata(storage, ApiPaths::manifest_latest_index_path()).await?;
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
    let bytes = read_deployed_metadata(storage, &ApiPaths::manifest_path(id)).await?;
    ManifestSnapshot::from_bytes(storage.tenant_id(), storage.workspace_id(), id, &bytes)
}

async fn read_deployed_metadata(storage: &ScopedStorage, path: &str) -> Result<Bytes> {
    read_metadata_if_present(storage, path)
        .await?
        .ok_or_else(|| Error::storage("deployed manifest metadata is temporarily unavailable"))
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
    let Some(bytes) = read_metadata_if_present(storage, &path).await? else {
        return Ok(None);
    };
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
    let Some(bytes) = read_metadata_if_present(storage, &path).await? else {
        return Ok(None);
    };
    let sha256 = hex::encode(Sha256::digest(&bytes));
    let plan = decode_accepted_run_plan(storage, run_id, plan_id, &bytes).await?;
    Ok(Some((plan, sha256)))
}

/// How a plan frozen through [`persist_plan`] selects the verified-output
/// dependency-release rule (`dependency_release.verified_output.v1`).
///
/// Every writer that freezes a run plan (manual runs, reruns and automation)
/// passes one, so all new runs get the same server-authored binding.
#[derive(Clone, Copy)]
pub enum DependencyRelease<'a> {
    /// Bind once the selected manifest supports the capability. If it does
    /// not yet, first establish the shared fold-capability barrier through the
    /// workspace compactor: in process with `compactor`, or remotely at
    /// `orch_compactor_url`. If the barrier cannot be established, the plan
    /// keeps the legacy rule.
    Barrier {
        /// In-process compactor used when no remote compactor is configured.
        compactor: &'a MicroCompactor,
        /// Remote compactor that owns this workspace's compaction, if any.
        orch_compactor_url: Option<&'a str>,
    },
    /// Use the shared activation preflight result without another barrier request.
    Preflight(bool),
    /// Bind unconditionally: accepting the plan publishes the capability
    /// together with the plan's events (the worker-pull pilot).
    Atomic,
}

impl DependencyRelease<'static> {
    /// Checks the selected barrier once before an automation activation reads its planning cut.
    /// A remote compactor owns the refresh lock so an older server can refuse without opening a fence.
    ///
    /// # Errors
    /// Returns an error if a pointer envelope refuses legacy effects.
    pub async fn preflight(
        storage: &ScopedStorage,
        compactor: &MicroCompactor,
        orch_compactor_url: Option<&str>,
    ) -> Result<Self> {
        let readiness = verified_output_ready(compactor, async {
            if let Some(url) = orch_compactor_url {
                crate::compaction_client::refresh_remote_capability(url, "refresh-verified-output")
                    .await
            } else {
                establish_verified_output(storage, compactor, None).await
            }
        })
        .await;
        verified_output_or_legacy(readiness).map(Self::Preflight)
    }

    /// Checks pointer authority before a fresh push submission can freeze a plan,
    /// using the same selected manifest to check the dependency-release barrier.
    ///
    /// # Errors
    /// Returns a refusal if either read observes pointer loss or an envelope
    /// that refuses legacy effects.
    /// Loss after preflight can leave staged artifacts; fenced publication
    /// still requires pointer authority.
    pub async fn preflight_push_submission(
        storage: &ScopedStorage,
        compactor: &MicroCompactor,
        orch_compactor_url: Option<&str>,
    ) -> Result<Self> {
        let readiness = verified_output_ready(
            compactor,
            establish_verified_output(storage, compactor, orch_compactor_url),
        )
        .await;
        match readiness {
            Err(error) if error.missing_manifest_pointer_message().is_some() => Err(error),
            readiness => verified_output_or_legacy(readiness).map(Self::Preflight),
        }
    }
}

async fn establish_verified_output(
    storage: &ScopedStorage,
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
) -> Result<()> {
    let capabilities = BTreeSet::from([
        super::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned(),
    ]);
    Box::pin(super::flow_service::establish_fold_capability_barrier(
        storage,
        compactor,
        orch_compactor_url,
        &capabilities,
    ))
    .await
}

async fn verified_output_ready(
    compactor: &MicroCompactor,
    establish: impl Future<Output = Result<()>>,
) -> Result<bool> {
    use super::fold_capabilities::{
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1 as CAPABILITY, manifest_supports,
    };
    if let Some(manifest) = compactor.visible_manifest_for_legacy_effects().await? {
        if manifest_supports(&manifest, CAPABILITY) {
            return Ok(true);
        }
        if manifest.uses_worker_pull() {
            return Ok(false);
        }
    }
    establish.await?;
    Ok(compactor
        .visible_manifest_for_legacy_effects()
        .await?
        .is_some_and(|manifest| manifest_supports(&manifest, CAPABILITY)))
}

fn verified_output_or_legacy(readiness: Result<bool>) -> Result<bool> {
    match readiness {
        Err(error) if error.refuses_legacy_pointer_effects() => Err(error),
        Err(error) => {
            tracing::warn!(
                %error,
                capability = super::fold_capabilities::DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1,
                "fold-capability barrier unavailable; the run keeps the legacy rule"
            );
            Ok(false)
        }
        Ok(ready) => Ok(ready),
    }
}

/// Binds the verified-output dependency-release rule to a plan about to be
/// frozen, establishing the rollout barrier first when needed.
async fn bind_dependency_release(
    storage: &ScopedStorage,
    plan: &mut AcceptedRunPlan,
    release: DependencyRelease<'_>,
) -> Result<()> {
    let already_bound = plan.binds_verified_output_release();
    let bind = match release {
        DependencyRelease::Atomic => true,
        DependencyRelease::Preflight(ready) => ready,
        DependencyRelease::Barrier {
            compactor,
            orch_compactor_url,
        } => {
            if already_bound {
                return match compactor.visible_manifest_for_legacy_effects().await {
                    Err(error) if error.refuses_legacy_pointer_effects() => Err(error),
                    _ => Ok(()),
                };
            }
            let readiness = verified_output_ready(
                compactor,
                establish_verified_output(storage, compactor, orch_compactor_url),
            )
            .await;
            verified_output_or_legacy(readiness)?
        }
    };
    if bind && !already_bound {
        plan.bind_verified_output_release()?;
    }
    Ok(())
}

/// Persists an accepted plan before publication, recovering a concurrent winner.
///
/// # Errors
/// Returns an error if the plan cannot be stored or an existing plan is invalid.
pub async fn freeze_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
    mut plan: AcceptedRunPlan,
    release: DependencyRelease<'_>,
) -> Result<(AcceptedRunPlan, String)> {
    match persist_plan(storage, run_id, plan_id, &mut plan, release).await {
        Ok(sha256) => Ok((plan, sha256)),
        Err(error) => load_frozen_plan(storage, run_id, plan_id)
            .await?
            .ok_or(error),
    }
}

/// Persists accepted plan bytes before publishing their events.
///
/// This is the one freeze path for run plans. It first applies the
/// server-authored verified-output dependency-release binding as `release`
/// directs, so manual runs, reruns and automation-created runs are bound the
/// same way.
///
/// # Errors
/// Returns an error if the plan cannot be validated or persisted.
pub async fn persist_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
    plan: &mut AcceptedRunPlan,
    release: DependencyRelease<'_>,
) -> Result<String> {
    bind_dependency_release(storage, plan, release).await?;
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
    use metrics_exporter_prometheus::PrometheusBuilder;

    #[test]
    fn legacy_ledger_shapes_are_classified_without_adoption() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/legacy_backfill_shapes.json"
        ))
        .unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let mut state = FoldState::new();
            for data in case["events"].as_array().unwrap() {
                let event_data: OrchestrationEventData =
                    serde_json::from_value(data.clone()).unwrap();
                state.fold_event(&OrchestrationEvent::new("tenant", "workspace", event_data));
            }
            if case["started"].as_bool() == Some(true) {
                let key = format!("backfill:{name}:chunk:0");
                let run_id = state.run_key_index[&key].run_id.clone();
                state.fold_event(&OrchestrationEvent::new(
                    "tenant",
                    "workspace",
                    OrchestrationEventData::RunTriggered {
                        run_id,
                        plan_id: "legacy-plan".into(),
                        trigger: TriggerInfo::Manual {
                            user_id: "legacy".into(),
                        },
                        root_assets: vec!["a.x".into()],
                        run_key: Some(key),
                        labels: HashMap::new(),
                        code_version: None,
                    },
                ));
            }
            let row = &state.backfills[name];
            assert_eq!(
                legacy_backfill_shape(row, &state, false),
                case["expected"].as_str(),
                "{name}"
            );
            if matches!(
                row.partition_selector,
                PartitionSelector::Range { .. } | PartitionSelector::Filter { .. }
            ) {
                assert_eq!(legacy_backfill_shape(row, &state, true), None);
            }
        }
    }

    #[tokio::test]
    async fn rejection_metric_counts_the_published_reservation_winner() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let rejected = |reason: &str| {
            OrchestrationEvent::new_with_idempotency_key(
                "tenant",
                "workspace",
                OrchestrationEventData::RunRequestRejected {
                    run_key: "backfill:bf:chunk:0:partition:k".into(),
                    reason: reason.into(),
                    message: "rejected".into(),
                    manifest_sha256: None,
                    planner_version: 1,
                },
                "run_request_rejected:backfill:bf:chunk:0:partition:k",
            )
        };
        let winner = freeze_rejection(&storage, &rejected("InvalidAssetKey"))
            .await
            .unwrap();
        let stale_loser = freeze_rejection(&storage, &rejected("InvalidSelection"))
            .await
            .unwrap();
        assert!(matches!(
            (&winner.data, &stale_loser.data),
            (
                OrchestrationEventData::RunRequestRejected { reason: winner, .. },
                OrchestrationEventData::RunRequestRejected { reason: loser, .. },
            ) if winner == "InvalidAssetKey" && winner == loser
        ));
        assert!(
            !handle
                .render()
                .contains("arco_flow_run_requests_rejected_total")
        );

        let mut integrity = winner.clone();
        if let OrchestrationEventData::RunRequestRejected { reason, .. } = &mut integrity.data {
            *reason = "FrozenPlanCorrupt".into();
        }
        record_published_rejections(&[stale_loser, integrity]);
        let rendered = handle.render();
        for (kind, reason) in [
            ("rejected", "InvalidAssetKey"),
            ("integrity", "FrozenPlanCorrupt"),
        ] {
            assert!(
                rendered.lines().any(|line| {
                    line.starts_with("arco_flow_run_requests_rejected_total{")
                        && line.contains(r#"controller="backfill""#)
                        && line.contains(&format!(r#"kind="{kind}""#))
                        && line.contains(&format!(r#"reason="{reason}""#))
                        && line.ends_with("} 1")
                }),
                "{rendered}"
            );
        }
    }

    /// An automation preflight asks the refresh route, and a push preflight asks
    /// `/compact`. This server gives both the same answer.
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    #[tokio::test]
    async fn only_a_protected_workspace_answer_stops_a_remote_preflight() {
        use crate::error::PROTECTED_WORKSPACE_CODE;
        use crate::service::{flow_conflict_response, flow_conflict_response_with_code};
        use axum::http::StatusCode;
        use axum::response::{IntoResponse as _, Response};

        let answers: [(fn() -> Response, bool); 4] = [
            (
                || flow_conflict_response_with_code(PROTECTED_WORKSPACE_CODE, "it is protected"),
                true,
            ),
            (|| flow_conflict_response("it is protected"), false),
            // An older compactor has no refresh route.
            (|| StatusCode::NOT_FOUND.into_response(), false),
            (|| StatusCode::INTERNAL_SERVER_ERROR.into_response(), false),
        ];
        for (answer, refused) in answers {
            let storage =
                ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
            MicroCompactor::provision_workspace(&storage).await.unwrap();
            let compactor = MicroCompactor::new(storage.clone());
            let app = axum::Router::new().fallback(move || async move { answer() });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

            let results = [
                DependencyRelease::preflight(&storage, &compactor, Some(&url)).await,
                DependencyRelease::preflight_push_submission(&storage, &compactor, Some(&url))
                    .await,
            ];
            server.abort();
            for result in results {
                if refused {
                    assert!(matches!(
                        result,
                        Err(Error::ProtectedWorkspace { message }) if message == "it is protected"
                    ));
                } else {
                    assert!(matches!(result, Ok(DependencyRelease::Preflight(false))));
                }
            }
        }
    }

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
            .delete(&ApiPaths::manifest_path("m1"))
            .await
            .unwrap();
        assert!(matches!(
            load_backfill_manifest(&storage, "bf").await,
            Err(Error::Configuration { .. })
        ));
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
        for (asset, start, end) in [
            ("a.regions", "central", "west"),
            ("a.daily", "2025-01-01", "2025-01-03"),
        ] {
            for key in snapshot.partition_range(asset, start, end).unwrap() {
                assert_eq!(
                    snapshot
                        .validate_partition_key(&[asset.into()], &key, None, Utc::now())
                        .unwrap(),
                    key
                );
            }
        }
        assert!(snapshot.partition_range("a.multi", "a", "z").is_err());
        assert_eq!(
            snapshot
                .validate_partition_key(&["a.regions".into()], "region=s:ZWFzdA", None, Utc::now())
                .unwrap(),
            "region=s:ZWFzdA"
        );
        assert!(
            snapshot
                .validate_partition_key(&["a.regions".into()], "region=s:bm9ydGg", None, Utc::now())
                .is_err()
        );
        assert!(
            snapshot
                .validate_partition_key(
                    &["a.regions".into()],
                    "date=d:2025-01-01",
                    None,
                    Utc::now()
                )
                .is_err()
        );
        assert_eq!(
            snapshot
                .validate_partition_key(
                    &["a.daily".into()],
                    "date=s:MjAyNS0wMS0wMQ",
                    None,
                    Utc::now()
                )
                .unwrap(),
            "date=d:2025-01-01"
        );
        assert!(
            snapshot
                .validate_partition_key(
                    &["a.daily".into()],
                    "date=s:MjAyNS0wMS0wMQ",
                    Some(Utc::now() - Duration::seconds(1)),
                    Utc::now()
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
            vec!["month=d:2025-01-01", "month=d:2025-02-01"]
        );
        assert_eq!(
            snapshot
                .partition_range("a.yearly", "2024", "2025")
                .unwrap(),
            vec!["year=d:2024-01-01", "year=d:2025-01-01"]
        );
        for (asset, start, end) in [
            ("a.hourly", "2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"),
            ("a.monthly", "2025-01", "2025-02"),
            ("a.yearly", "2024", "2025"),
        ] {
            for key in snapshot.partition_range(asset, start, end).unwrap() {
                assert_eq!(
                    snapshot
                        .validate_partition_key(&[asset.into()], &key, Some(Utc::now()), Utc::now())
                        .unwrap(),
                    key
                );
            }
        }
    }

    #[cfg(feature = "test-utils")]
    proptest::proptest! {
        #[test]
        fn generated_month_keys_are_normalizer_fixed_points(year in 1970_i32..2100, month in 1_u32..13) {
            let bytes = br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[{"key":{"namespace":"a","name":"monthly"},"id":"m","partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"month"}]}}]}"#;
            let snapshot = ManifestSnapshot::from_bytes("tenant", "workspace", "m1", bytes).unwrap();
            let bound = format!("{year:04}-{month:02}");
            let now = Utc::now();
            let generated = snapshot.partition_range("a.monthly", &bound, &bound).unwrap();
            for key in generated {
                let parsed = PartitionKey::parse(&key).unwrap();
                let dimensions: HashMap<_, _> = parsed.iter().map(|(key, value)| (key.clone(), value.clone())).collect();
                let spec = PartitioningSpec::from_value(&snapshot.partitioning["a.monthly"]);
                let manual = normalize_partition_key(&dimensions, &spec, Some(now), now).unwrap().0.canonical_string();
                let automation = snapshot.validate_partition_key(&["a.monthly".into()], &key, Some(now), now).unwrap();
                proptest::prop_assert_eq!(&manual, &key);
                proptest::prop_assert_eq!(&automation, &key);
            }
        }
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

    /// `src` and `joined` are unpartitioned, `totals` and `regional` share the
    /// static `region` dimension, `daily` is time-partitioned, and `report` is
    /// an unpartitioned downstream of `totals`.
    const SCOPE_MANIFEST: &[u8] = br#"{"manifestId":"m1","tenantId":"tenant","workspaceId":"workspace","codeVersionId":"v1","manifestVersion":"1.0","fingerprint":"fp","git":{},"schedules":[],"deployedAt":"2025-01-01T00:00:00Z","deployedBy":"test","metadata":null,"assets":[
        {"key":{"namespace":"g","name":"src"},"id":"1"},
        {"key":{"namespace":"g","name":"regional"},"id":"2","partitioning":{"dimensions":[{"name":"region","kind":"static","values":["east","west"]}]}},
        {"key":{"namespace":"g","name":"daily"},"id":"3","partitioning":{"dimensions":[{"name":"date","kind":"time","granularity":"day"}]}},
        {"key":{"namespace":"g","name":"joined"},"id":"4","partitioning":{"is_partitioned":false},"dependencies":[{"upstreamKey":{"namespace":"g","name":"src"}}]},
        {"key":{"namespace":"g","name":"totals"},"id":"5","partitioning":{"dimensions":[{"name":"region","kind":"static","values":["east","west"]}]},"dependencies":[{"upstreamKey":{"namespace":"g","name":"joined"}},{"upstreamKey":{"namespace":"g","name":"regional"}}]},
        {"key":{"namespace":"g","name":"mixed"},"id":"6","partitioning":{"dimensions":[{"name":"region","kind":"static","values":["east","west"]}]},"dependencies":[{"upstreamKey":{"namespace":"g","name":"daily"}}]},
        {"key":{"namespace":"g","name":"report"},"id":"7","dependencies":[{"upstreamKey":{"namespace":"g","name":"totals"}}]}
    ]}"#;

    fn scope_snapshot() -> ManifestSnapshot {
        ManifestSnapshot::from_bytes("tenant", "workspace", "m1", SCOPE_MANIFEST).unwrap()
    }

    fn east() -> String {
        let mut key = PartitionKey::new();
        key.insert("region", ScalarValue::String("east".into()));
        key.canonical_string()
    }

    fn planned_keys(tasks: &[TaskDef]) -> BTreeMap<String, Option<String>> {
        tasks
            .iter()
            .map(|task| (task.key.clone(), task.partition_key.clone()))
            .collect()
    }

    // G0-PROPOSED-UPSTREAM-PARTITION: the key reaches only partitioned assets.
    #[test]
    fn selected_partition_key_reaches_only_partitioned_tasks() {
        let snapshot = scope_snapshot();
        let east = east();
        let tasks = snapshot
            .plan_tasks(
                &["g.totals".into()],
                SelectionOptions {
                    include_upstream: true,
                    include_downstream: true,
                },
                Some(&east),
                None,
                Utc::now(),
            )
            .unwrap();
        assert_eq!(
            planned_keys(&tasks),
            BTreeMap::from([
                ("g.joined".to_string(), None),
                ("g.regional".to_string(), Some(east.clone())),
                ("g.report".to_string(), None),
                ("g.src".to_string(), None),
                ("g.totals".to_string(), Some(east.clone())),
            ])
        );
        // Scoping never changes the planned graph.
        let unscoped = build_task_defs_for_selection(
            &snapshot.graph,
            &["g.totals".into()],
            SelectionOptions {
                include_upstream: true,
                include_downstream: true,
            },
            Some(&east),
        )
        .unwrap();
        assert_eq!(tasks.len(), unscoped.len());
        for (scoped, unscoped) in tasks.iter().zip(&unscoped) {
            assert_eq!(scoped.key, unscoped.key);
            assert_eq!(scoped.depends_on, unscoped.depends_on);
            assert_eq!(
                scoped.requires_visible_output,
                unscoped.requires_visible_output
            );
        }
    }

    #[test]
    fn unpartitioned_run_plans_no_partition_keys() {
        let tasks = scope_snapshot()
            .plan_tasks(
                &["g.totals".into()],
                SelectionOptions {
                    include_upstream: true,
                    include_downstream: false,
                },
                None,
                None,
                Utc::now(),
            )
            .unwrap();
        assert!(tasks.iter().all(|task| task.partition_key.is_none()));
    }

    // A partitioned upstream that cannot name the selected key is not run
    // unscoped or with a key it cannot name: the plan is rejected.
    #[test]
    fn partitioned_task_that_rejects_the_key_rejects_the_plan() {
        let error = scope_snapshot()
            .plan_tasks(
                &["g.mixed".into()],
                SelectionOptions {
                    include_upstream: true,
                    include_downstream: false,
                },
                Some(&east()),
                None,
                Utc::now(),
            )
            .unwrap_err();
        let TaskPlanError::Partition(error) = error else {
            panic!("expected a partition rejection, got {error:?}");
        };
        assert_eq!(error.reason, "DimensionMismatch");
        assert!(error.message.contains("g.daily"), "{}", error.message);
    }

    #[test]
    fn scope_partition_key_normalizes_through_the_shared_normalizer() {
        let snapshot = scope_snapshot();
        let now = Utc::now();
        let key = PartitionKey::parse(&east()).unwrap();
        let unpartitioned = PartitioningSpec::from_value(&snapshot.partitioning["g.src"]);
        assert_eq!(
            scope_partition_key(&unpartitioned, &key, None, now).unwrap(),
            None
        );
        let regional = PartitioningSpec::from_value(&snapshot.partitioning["g.regional"]);
        assert_eq!(
            scope_partition_key(&regional, &key, None, now).unwrap(),
            Some(east())
        );
        let mut undeclared = PartitionKey::new();
        undeclared.insert("region", ScalarValue::String("north".into()));
        assert_eq!(
            scope_partition_key(&regional, &undeclared, None, now)
                .unwrap_err()
                .reason,
            "ValueNotAllowed"
        );
    }

    // Automation shares the planner: roots only, keyed by the validated key.
    #[test]
    fn automation_plans_through_the_shared_scoping() {
        let snapshot = scope_snapshot();
        let east = east();
        let plan = plan_automation(
            &snapshot,
            AutomationPlanRequest {
                tenant: "tenant",
                workspace: "workspace",
                run_id: "run",
                plan_id: "plan",
                run_key: "key",
                selection: &["g.totals".into(), "g.regional".into()],
                partitions: Some(std::slice::from_ref(&east)),
                trigger: TriggerInfo::Manual {
                    user_id: "user".into(),
                },
                labels: HashMap::new(),
                partition_time_string_cutoff: None,
                evaluation_time: Utc::now(),
            },
        )
        .unwrap();
        let Some(OrchestrationEventData::PlanCreated { tasks, .. }) =
            plan.events.get(1).map(|event| &event.data)
        else {
            panic!("expected a plan event");
        };
        assert_eq!(
            planned_keys(tasks),
            BTreeMap::from([
                ("g.regional".to_string(), Some(east.clone())),
                ("g.totals".to_string(), Some(east)),
            ])
        );
    }

    fn frozen_declarations(snapshot: &ManifestSnapshot) -> BTreeMap<String, Value> {
        snapshot
            .task_payloads
            .iter()
            .filter_map(|(key, payload)| {
                frozen_task_partitioning(payload)
                    .map(|declaration| (key.clone(), declaration.clone()))
            })
            .collect()
    }

    /// Tasks as the planner stamped them before upstream scoping.
    fn old_shape_tasks(snapshot: &ManifestSnapshot, root: &str, key: &str) -> Vec<TaskDef> {
        build_task_defs_for_selection(
            &snapshot.graph,
            &[root.into()],
            SelectionOptions {
                include_upstream: true,
                include_downstream: false,
            },
            Some(key),
        )
        .unwrap()
    }

    fn daily_key(value: ScalarValue) -> String {
        let mut key = PartitionKey::new();
        key.insert("date", value);
        key.canonical_string()
    }

    #[test]
    fn inherited_keys_are_validated_against_frozen_declarations() {
        let snapshot = scope_snapshot();
        let declarations = frozen_declarations(&snapshot);
        let east = east();
        let mut tasks = old_shape_tasks(&snapshot, "g.totals", &east);
        scope_inherited_partition_keys(&mut tasks, &declarations, Utc::now()).unwrap();
        assert_eq!(
            planned_keys(&tasks),
            BTreeMap::from([
                ("g.joined".to_string(), None),
                ("g.regional".to_string(), Some(east.clone())),
                ("g.src".to_string(), None),
                ("g.totals".to_string(), Some(east.clone())),
            ])
        );

        // The old planner stamped the region key on the daily upstream; a
        // rerun must not freeze a key that asset does not accept.
        let mut mixed = old_shape_tasks(&snapshot, "g.mixed", &east);
        let error =
            scope_inherited_partition_keys(&mut mixed, &declarations, Utc::now()).unwrap_err();
        assert_eq!(error.reason, "DimensionMismatch");
        assert!(error.message.contains("g.daily"), "{}", error.message);

        // A keyed task without a frozen declaration fails closed; an unkeyed
        // one needs none.
        let mut missing = declarations;
        missing.remove("g.regional");
        let mut keyed = old_shape_tasks(&snapshot, "g.totals", &east);
        let error = scope_inherited_partition_keys(&mut keyed, &missing, Utc::now()).unwrap_err();
        assert_eq!(error.reason, "FrozenDeclarationMissing");
        assert!(error.message.contains("g.regional"), "{}", error.message);
        let mut unkeyed = build_task_defs_for_selection(
            &snapshot.graph,
            &["g.totals".into()],
            SelectionOptions {
                include_upstream: true,
                include_downstream: false,
            },
            None,
        )
        .unwrap();
        scope_inherited_partition_keys(&mut unkeyed, &BTreeMap::new(), Utc::now()).unwrap();
        assert!(unkeyed.iter().all(|task| task.partition_key.is_none()));
    }

    #[test]
    fn inherited_time_string_keeps_its_spelling_but_not_invalid_values() {
        let snapshot = scope_snapshot();
        let daily = PartitioningSpec::from_value(&snapshot.partitioning["g.daily"]);
        let now = Utc::now();
        let cutoff = Some(now - Duration::days(1));
        let legacy = daily_key(ScalarValue::String("2025-01-01".into()));
        // A fresh plan after the cutoff rejects the string encoding ...
        assert_eq!(
            scope_partition_key(&daily, &PartitionKey::parse(&legacy).unwrap(), cutoff, now)
                .unwrap_err()
                .reason,
            "TimeStringAfterCutoff"
        );
        // ... but a key accepted before the cutoff stays valid, spelled as accepted.
        assert_eq!(
            scope_inherited_partition_key(&daily, &legacy, now).unwrap(),
            Some(legacy.clone())
        );
        let typed = daily_key(ScalarValue::Date("2025-01-01".into()));
        assert_eq!(
            scope_inherited_partition_key(&daily, &typed, now).unwrap(),
            Some(typed)
        );
        // Value, dimension and type checks are not relaxed.
        let invalid_value = daily_key(ScalarValue::String("2025-02-30".into()));
        assert_eq!(
            scope_inherited_partition_key(&daily, &invalid_value, now)
                .unwrap_err()
                .reason,
            "InvalidPartitionKey"
        );
        assert_eq!(
            scope_inherited_partition_key(&daily, &east(), now)
                .unwrap_err()
                .reason,
            "DimensionMismatch"
        );
        let wrong_type = daily_key(ScalarValue::Int64(20_250_101));
        assert_eq!(
            scope_inherited_partition_key(&daily, &wrong_type, now)
                .unwrap_err()
                .reason,
            "PartitionValueTypeMismatch"
        );
        // An unpartitioned asset runs without the inherited key.
        let src = PartitioningSpec::from_value(&snapshot.partitioning["g.src"]);
        assert_eq!(
            scope_inherited_partition_key(&src, &legacy, now).unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn rerun_declarations_recover_only_from_the_frozen_manifest() {
        let storage =
            ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
        let snapshot = scope_snapshot();
        let east = east();
        let tasks = old_shape_tasks(&snapshot, "g.totals", &east);
        // A parent plan that froze its manifest but no task declarations.
        let mut parent = AcceptedRunPlan {
            version: 1,
            manifest: Some(snapshot.manifest.clone()),
            native_delta: None,
            events: vec![],
            task_payloads: tasks
                .iter()
                .map(|task| (task.key.clone(), serde_json::json!({})))
                .collect(),
        };
        // The frozen manifest is gone: nothing to recover from.
        let declarations = rerun_partition_declarations(&storage, Some(&parent), &tasks)
            .await
            .unwrap();
        assert!(declarations.is_empty());

        storage
            .put_raw(
                &ApiPaths::manifest_path("m1"),
                Bytes::from_static(SCOPE_MANIFEST),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let declarations = rerun_partition_declarations(&storage, Some(&parent), &tasks)
            .await
            .unwrap();
        assert_eq!(
            declarations.keys().cloned().collect::<Vec<_>>(),
            vec!["g.joined", "g.regional", "g.src", "g.totals"]
        );
        let mut scoped = tasks.clone();
        scope_inherited_partition_keys(&mut scoped, &declarations, Utc::now()).unwrap();
        assert_eq!(planned_keys(&scoped)["g.src"], None);
        assert_eq!(planned_keys(&scoped)["g.totals"], Some(east));

        // A manifest that no longer matches the frozen checksum fails closed.
        parent.manifest = Some(AcceptedManifestRef {
            manifest_id: "m1".into(),
            sha256: "0".repeat(64),
        });
        assert!(
            rerun_partition_declarations(&storage, Some(&parent), &tasks)
                .await
                .is_err()
        );
        // Without a parent plan nothing is recovered.
        assert!(
            rerun_partition_declarations(&storage, None, &tasks)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
