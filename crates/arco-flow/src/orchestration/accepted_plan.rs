//! Immutable execution intent shared by API acceptance, recovery, and dispatch.

use std::collections::BTreeMap;

use arco_core::managed_delta_snapshot::{
    MANAGED_DELTA_SNAPSHOT_PAYLOAD, ManagedDeltaSnapshotBinding,
};
use arco_core::storage::StorageBackend;
use arco_core::{ApiPaths, Redacted, ScopedStorage, WritePrecondition, WriteResult};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use ulid::Ulid;

use super::events::{OrchestrationEvent, OrchestrationEventData};
use super::fold_capabilities::{self, DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1};
pub use super::retry_policy::{RETRY_POLICY_LABEL, RIVERS_RETRY_PROFILE};
use crate::error::{Error, Result};

/// Server-owned run label binding the accepted plan's canonical bytes.
pub const ACCEPTED_PLAN_SHA256_LABEL: &str = "arco.accepted_plan_sha256";

const MAX_ACCEPTED_METADATA_BYTES: u64 = 16 * 1024 * 1024;

/// Immutable deployed manifest required by an accepted plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcceptedManifestRef {
    /// Deployed manifest identifier.
    pub manifest_id: String,
    /// SHA-256 of the exact stored manifest bytes.
    pub sha256: String,
}

/// Managed Delta destination and submitting principal frozen with a native output plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeDeltaTarget {
    /// Registered table ID.
    pub table_id: String,
    /// Scope-relative registered table root.
    pub table_root: String,
    /// Verified physical table URI for an allocated analytical placement.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_analytical_location"
    )]
    pub analytical_location: Option<Redacted<String>>,
    /// Principal whose current write authority gates publication authorization.
    pub principal: String,
}

// Serde passes a reference to the field, including its Option wrapper.
#[allow(clippy::ref_option)]
fn serialize_analytical_location<S: serde::Serializer>(
    location: &Option<Redacted<String>>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    location
        .as_ref()
        .map(Redacted::expose_str)
        .serialize(serializer)
}

/// Versioned plan containing the exact accepted events and worker payloads.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcceptedRunPlan {
    /// Descriptor format, one for legacy plans and two for a bound retry policy.
    pub version: u32,
    /// Immutable deployed manifest, absent for legacy-derived reruns.
    pub manifest: Option<AcceptedManifestRef>,
    /// The single native output destination, when the scoped pilot enables it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_delta: Option<NativeDeltaTarget>,
    /// Original run and plan events, in publication order.
    pub events: Vec<OrchestrationEvent>,
    /// Exact execution, code, resources and I/O declarations by task key.
    pub task_payloads: BTreeMap<String, Value>,
}

pub(super) fn plan_path(plan_id: &str) -> Result<String> {
    if plan_id.is_empty()
        || !plan_id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err(Error::configuration("invalid accepted plan identifier"));
    }
    Ok(format!("accepted_plans/{plan_id}.json"))
}

impl AcceptedRunPlan {
    /// Binds the verified-output dependency-release rule before the plan is frozen.
    ///
    /// The rule is recorded as the server-authored fold capability
    /// [`DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1`] on the frozen run event and on
    /// the frozen plan event, both part of the plan's canonical bytes. The plan
    /// event carries it so that task events a replay folds before the run
    /// event still follow the rule. Plans persisted without it keep releasing
    /// dependencies on computation success. Writers bind it through
    /// `interim_manifest_planning::persist_plan`, which first establishes the
    /// rollout barrier.
    ///
    /// # Errors
    /// Rejects plans that lack a run event, are already bound, or carry a checksum label.
    pub fn with_verified_output_release(mut self) -> Result<Self> {
        self.bind_verified_output_release()?;
        Ok(self)
    }

    /// In-place form of [`Self::with_verified_output_release`].
    ///
    /// # Errors
    /// Rejects plans that lack a run event, are already bound, or carry a checksum label.
    pub fn bind_verified_output_release(&mut self) -> Result<()> {
        let Some((run_event, rest)) = self.events.split_first_mut() else {
            return Err(Error::configuration("accepted plan lacks run event"));
        };
        let OrchestrationEventData::RunTriggered { labels, .. } = &run_event.data else {
            return Err(Error::configuration("accepted plan lacks run event"));
        };
        let plan_event = rest
            .iter_mut()
            .find(|event| matches!(event.data, OrchestrationEventData::PlanCreated { .. }));
        if !run_event.fold_capabilities.is_empty()
            || labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL)
            || plan_event
                .as_ref()
                .is_some_and(|event| !event.fold_capabilities.is_empty())
        {
            return Err(Error::configuration(
                "incompatible dependency release binding",
            ));
        }
        run_event
            .fold_capabilities
            .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
        if let Some(plan_event) = plan_event {
            plan_event
                .fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.into());
        }
        Ok(())
    }

    /// Returns whether the plan's frozen run event binds the verified-output
    /// dependency-release rule.
    #[must_use]
    pub fn binds_verified_output_release(&self) -> bool {
        self.events.first().is_some_and(|event| {
            event
                .fold_capabilities
                .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
        })
    }

    /// Binds the pinned Rivers compatibility policy and final event order before acceptance.
    ///
    /// # Errors
    /// Rejects prebound labels, invalid event identities, and incompatible plans.
    pub fn with_rivers_retry_policy(mut self) -> Result<Self> {
        let [run_event, plan_event] = self.events.as_mut_slice() else {
            return Err(Error::configuration(
                "accepted plan must contain two events",
            ));
        };
        let OrchestrationEventData::RunTriggered { labels, .. } = &mut run_event.data else {
            return Err(Error::configuration("accepted plan lacks run event"));
        };
        let OrchestrationEventData::PlanCreated { tasks, .. } = &plan_event.data else {
            return Err(Error::configuration("accepted plan lacks task event"));
        };
        if self.version != 1
            || labels.contains_key(RETRY_POLICY_LABEL)
            || labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL)
            || tasks.iter().any(|task| task.max_attempts == 0)
        {
            return Err(Error::configuration(
                "incompatible Rivers retry policy binding",
            ));
        }
        let run_event_id = run_event
            .event_id
            .parse::<Ulid>()
            .map_err(|_| Error::configuration("Rivers plan requires server event identities"))?;
        plan_event
            .event_id
            .parse::<Ulid>()
            .map_err(|_| Error::configuration("Rivers plan requires server event identities"))?;
        if plan_event.event_id <= run_event.event_id {
            let next = u128::from(run_event_id)
                .checked_add(1)
                .ok_or_else(|| Error::configuration("accepted event identity overflow"))?;
            plan_event.event_id = Ulid::from(next).to_string();
        }
        labels.insert(RETRY_POLICY_LABEL.into(), RIVERS_RETRY_PROFILE.into());
        self.version = 2;
        Ok(self)
    }

    /// Persists the plan before reserving a run key or publishing run events.
    ///
    /// # Errors
    /// Refuses noncanonical payloads, inconsistent identity, a different existing plan,
    /// or a workspace owned by durable push.
    pub async fn persist(
        &self,
        storage: &ScopedStorage,
        run_id: &str,
        plan_id: &str,
    ) -> Result<String> {
        super::compactor::service::refuse_durable_push_journal(storage).await?;
        self.validate(storage, run_id, plan_id)?;
        let bytes = arco_core::canonical_json::to_canonical_bytes(self)
            .map_err(|e| Error::serialization(e.to_string()))?;
        if bytes.len() as u64 > MAX_ACCEPTED_METADATA_BYTES {
            return Err(Error::configuration("accepted plan exceeds 16 MiB"));
        }
        let sha256 = hex::encode(Sha256::digest(&bytes));
        let path = plan_path(plan_id)?;
        match storage
            .put_raw(
                &path,
                Bytes::from(bytes.clone()),
                WritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => {}
            WriteResult::PreconditionFailed { .. } => {
                if storage.get_raw(&path).await?.as_ref() != bytes.as_slice() {
                    return Err(Error::configuration("accepted plan identity conflict"));
                }
            }
        }
        Ok(sha256)
    }

    fn validate(&self, storage: &ScopedStorage, run_id: &str, plan_id: &str) -> Result<()> {
        let [run_event, plan_event] = self.events.as_slice() else {
            return Err(Error::configuration(
                "accepted plan must contain two events",
            ));
        };
        if !matches!(self.version, 1 | 2)
            || self.events.len() != 2
            || self.events.iter().any(|e| {
                e.tenant_id != storage.tenant_id() || e.workspace_id != storage.workspace_id()
            })
        {
            return Err(Error::configuration(
                "invalid accepted plan version or scope",
            ));
        }
        let OrchestrationEventData::RunTriggered {
            run_id: run,
            plan_id: plan,
            labels,
            run_key,
            ..
        } = &run_event.data
        else {
            return Err(Error::configuration("accepted plan lacks run event"));
        };
        let OrchestrationEventData::PlanCreated {
            run_id: planned_run,
            plan_id: planned_id,
            tasks,
        } = &plan_event.data
        else {
            return Err(Error::configuration("accepted plan lacks task event"));
        };
        if self.version == 2
            && (labels.get(RETRY_POLICY_LABEL).map(String::as_str) != Some(RIVERS_RETRY_PROFILE)
                || labels.contains_key(ACCEPTED_PLAN_SHA256_LABEL)
                || tasks.iter().any(|task| task.max_attempts == 0)
                || run_event.event_id.parse::<Ulid>().is_err()
                || plan_event.event_id.parse::<Ulid>().is_err()
                || run_event.event_id >= plan_event.event_id)
        {
            return Err(Error::configuration("unsupported accepted retry policy"));
        }
        if let Some(capability) = fold_capabilities::first_unsupported(
            self.events
                .iter()
                .flat_map(|event| event.fold_capabilities.iter()),
        ) {
            return Err(Error::configuration(format!(
                "accepted plan requires unsupported fold capability '{capability}'"
            )));
        }
        // The run and plan events carry the identical binding: both bound or
        // both unbound. A plan bound on only one of them would fold its task
        // events under a rule that depends on fold order, so it is invalid,
        // and recovering one fails closed.
        if plan_event.fold_capabilities != run_event.fold_capabilities {
            return Err(Error::configuration(
                "accepted plan integrity: the run and plan events bind different fold capabilities",
            ));
        }
        for payload in self.task_payloads.values() {
            if let Some(input) = accepted_delta_snapshot(payload)? {
                if self.version != 2
                    || self.native_delta.is_some()
                    || run_key.as_deref().is_none_or(str::is_empty)
                    || !matches!(tasks.as_slice(), [task] if !task.requires_visible_output && task.depends_on.is_empty())
                    || input.arco_reference(storage).is_none()
                {
                    return Err(Error::configuration(
                        "invalid accepted managed Delta reader binding",
                    ));
                }
            } else if payload.pointer("/asset/io/managedDeltaSnapshot").is_some() {
                return Err(Error::configuration(
                    "missing accepted managed Delta reader binding",
                ));
            }
        }
        if run != run_id
            || plan != plan_id
            || planned_run != run_id
            || planned_id != plan_id
            || tasks
                .iter()
                .any(|task| !self.task_payloads.contains_key(&task.key))
            || self.task_payloads.len() != tasks.len()
        {
            return Err(Error::configuration(
                "accepted plan identity or payload mismatch",
            ));
        }
        Ok(())
    }

    /// Returns the tasks of the plan event, when the plan has one.
    #[must_use]
    pub fn planned_tasks(&self) -> Option<&[super::events::TaskDef]> {
        self.events.iter().find_map(|event| match &event.data {
            OrchestrationEventData::PlanCreated { tasks, .. } => Some(tasks.as_slice()),
            _ => None,
        })
    }

    /// Returns the original events with their server-owned integrity binding.
    #[must_use]
    pub fn publication_events(&self, sha256: &str) -> Vec<OrchestrationEvent> {
        let mut events = self.events.clone();
        if let Some(OrchestrationEvent {
            data: OrchestrationEventData::RunTriggered { labels, .. },
            ..
        }) = events.first_mut()
        {
            labels.insert(ACCEPTED_PLAN_SHA256_LABEL.into(), sha256.into());
        }
        events
    }
}

/// Reads only the accepted identity, never the latest manifest.
///
/// # Errors
/// Missing, corrupt, cross-scope, or modified frozen references block recovery and dispatch.
pub async fn load_accepted_run_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
    sha256: &str,
) -> Result<AcceptedRunPlan> {
    let bytes = read_metadata(storage, &plan_path(plan_id)?).await?;
    if hex::encode(Sha256::digest(&bytes)) != sha256 {
        return Err(Error::configuration("accepted plan checksum mismatch"));
    }
    decode_accepted_run_plan(storage, run_id, plan_id, &bytes).await
}

pub(super) async fn decode_accepted_run_plan(
    storage: &ScopedStorage,
    run_id: &str,
    plan_id: &str,
    bytes: &[u8],
) -> Result<AcceptedRunPlan> {
    let plan: AcceptedRunPlan =
        serde_json::from_slice(bytes).map_err(|e| Error::serialization(e.to_string()))?;
    plan.validate(storage, run_id, plan_id)?;
    if let Some(manifest) = &plan.manifest {
        let bytes = read_metadata(storage, &ApiPaths::manifest_path(&manifest.manifest_id)).await?;
        if hex::encode(Sha256::digest(&bytes)) != manifest.sha256 {
            return Err(Error::configuration("accepted manifest checksum mismatch"));
        }
    }
    Ok(plan)
}

pub(super) fn accepted_delta_snapshot(
    payload: &Value,
) -> Result<Option<ManagedDeltaSnapshotBinding>> {
    payload
        .get(MANAGED_DELTA_SNAPSHOT_PAYLOAD)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|error| Error::serialization(error.to_string()))
        })
        .transpose()
}

pub(super) async fn read_metadata(storage: &ScopedStorage, path: &str) -> Result<Bytes> {
    read_metadata_if_present(storage, path)
        .await?
        .ok_or_else(|| Error::configuration("accepted metadata reference is missing"))
}

pub(super) async fn read_metadata_if_present(
    storage: &ScopedStorage,
    path: &str,
) -> Result<Option<Bytes>> {
    let Some(meta) = storage.head_raw(path).await? else {
        return Ok(None);
    };
    if meta.size == 0 || meta.size > MAX_ACCEPTED_METADATA_BYTES {
        return Err(Error::configuration(
            "accepted metadata exceeds its size limit",
        ));
    }
    // One extra byte detects growth between HEAD and GET without reading an unbounded object.
    let read_limit = meta.size + 1;
    let bytes = storage
        .get_range(path, 0..read_limit)
        .await
        .map_err(|error| match error {
            arco_core::Error::NotFound(_) => {
                Error::storage("accepted metadata changed during read")
            }
            other => other.into(),
        })?;
    if bytes.len() as u64 != meta.size {
        return Err(Error::storage("accepted metadata changed during read"));
    }
    Ok(Some(bytes))
}

/// Adds the frozen payload and input bindings to a dispatch or repair envelope.
///
/// The envelope's `inputs` are the accepted plan's bindings for the task
/// ([`super::callbacks::task_inputs_for_plan`]), present even when the plan
/// binds none, so a worker can tell an unbound input from an older control
/// plane.
///
/// # Errors
/// Refuses a mismatched run or an unavailable accepted plan. Legacy runs retain their old payload
/// and carry no input bindings.
pub async fn populate_accepted_payload(
    storage: &ScopedStorage,
    run: &super::compactor::fold::RunRow,
    envelope: &mut arco_worker_contract::WorkerDispatchEnvelope,
) -> Result<()> {
    if run.run_id != envelope.run_id
        || envelope.tenant_id != storage.tenant_id()
        || envelope.workspace_id != storage.workspace_id()
    {
        return Err(Error::dispatch("dispatch run identity mismatch"));
    }
    if let Some(sha256) = run.labels.get(ACCEPTED_PLAN_SHA256_LABEL) {
        let plan = load_accepted_run_plan(storage, &run.run_id, &run.plan_id, sha256).await?;
        envelope.payload = plan
            .task_payloads
            .get(&envelope.task_key)
            .cloned()
            .ok_or_else(|| Error::dispatch("accepted task payload is missing"))?;
        envelope.inputs = Some(
            plan.planned_tasks()
                .and_then(|tasks| super::callbacks::task_inputs_for_plan(tasks, &envelope.task_key))
                .ok_or_else(|| Error::dispatch("accepted plan does not plan this task"))?,
        );
    }
    Ok(())
}
