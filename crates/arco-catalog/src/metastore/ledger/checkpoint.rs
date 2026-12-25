//! Durable receipt for one prepared ADR-045 stage step per frozen plan.
//! Recovery only adopts an intent already claimed by the caller's stage protocol.

use arco_core::BoundScope;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::protocol::{LedgerProtocolActivationV1, require_ledger_protocol};
use super::slots::{ExactPut, ExactSlotMode};
use super::{MetastoreLedger, MetastoreLedgerWatermark, event_path};
use crate::authz::formats::require_new_format_writes;
use crate::authz::migration::{PlanOptions, ValidatedPlan, preflight};
use crate::error::{CatalogError, Result};
use crate::manifest::compute_manifest_hash;
use crate::metastore::events::{GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepared {
    version: u32,
    scope: BoundScope,
    plan_id: String,
    activation: LedgerProtocolActivationV1,
    predecessor: Option<MetastoreLedgerWatermark>,
    target: MetastoreLedgerWatermark,
    event_json: String,
}

#[derive(Serialize)]
struct Completed<'a> {
    version: u32,
    prepared_sha256: String,
    successor: &'a MetastoreLedgerWatermark,
}

fn conflict(reason: &str) -> CatalogError {
    CatalogError::PreconditionFailed {
        message: format!("authz migration stage checkpoint: {reason}"),
    }
}

fn checkpoint_prefix(plan_id: &str) -> Result<String> {
    let digest = plan_id
        .strip_prefix("sha256:")
        .ok_or_else(|| conflict("invalid plan ID"))?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(conflict("invalid plan ID"));
    }
    Ok(format!("ledger/metastore-migration/{digest}"))
}

fn encode(record: &impl Serialize) -> Result<Bytes> {
    serde_json::to_vec(record)
        .map(Bytes::from)
        .map_err(|error| CatalogError::Serialization {
            message: format!("authz migration stage checkpoint: {error}"),
        })
}

impl MetastoreLedger {
    /// Read-only field validation of a fresh name-keyed grant candidate at the
    /// observed frozen cut. JSON formatting and key order are immaterial.
    ///
    /// Checkpoint preparation and intent claim have no call to this check.
    /// Success authorizes neither operation.
    /// An intent alone can be adopted by ordinary ledger recovery. A future
    /// publication protocol must fence catalog, identity, and deployment
    /// changes through the write and decide which publication policy generic
    /// adopters must enforce.
    pub(crate) async fn validate_fresh_migration_stage(
        &self,
        options: PlanOptions,
        report: &Value,
        activation: &LedgerProtocolActivationV1,
        source_id: &str,
        event_json: &str,
    ) -> Result<()> {
        let event: MetastoreEvent = serde_json::from_str(event_json)
            .map_err(|_| conflict("invalid stage candidate JSON"))?;
        let mut supplied: Value = serde_json::from_str(event_json)
            .map_err(|_| conflict("invalid stage candidate JSON"))?;
        // The shared reader ignores unknown fields. New stage candidates must
        // round-trip by value, including nested fields. Explicit null is the
        // same as an omitted optional identity cut.
        if let Some(grant) = supplied.get_mut("mutation").and_then(Value::as_object_mut)
            && grant.get("identity_cut").is_some_and(Value::is_null)
        {
            grant.remove("identity_cut");
        }
        if supplied
            != serde_json::to_value(&event)
                .map_err(|_| conflict("invalid stage candidate fields"))?
        {
            return Err(conflict("stage candidate contains unknown fields"));
        }
        let plan = preflight(self.storage.clone(), options, report).await?;
        let (_, predecessor) = plan.stage_pre_state(&self.storage, &activation.activation_id)?;
        let grant = self.validate_stage_event(predecessor, &event)?;
        plan.validate_stage_mapping(source_id, grant)?;
        self.require_migration_stage_activation(activation).await?;
        self.prove_exact_slot_prefix(
            predecessor,
            &event,
            activation.legacy_boundary.as_ref(),
            ExactSlotMode::RecoverStage,
        )
        .await?;

        // Reobserve the head and its next slot after the prefix scan. The
        // head guard probes the next reservation and intent by key. A bare
        // event key can exist independently of both.
        let head = self.migration_head().await?;
        if head.watermark.as_ref() != predecessor || head.activation.as_ref() != Some(activation) {
            return Err(conflict("expected predecessor or activation changed"));
        }
        if self
            .storage
            .head_raw(&event_path(&event.event_id))
            .await?
            .is_some()
        {
            return Err(conflict("stage candidate event key is occupied"));
        }
        Ok(())
    }

    /// Persists the exact candidate before a caller can claim its ledger intent.
    ///
    /// The caller must hold the deployment drain and stage admission fence
    /// from preflight through any later claim, excluding changes to the
    /// pre-state and format. This path does not call the separate read-only
    /// stage candidate check. An idempotent preparation acknowledges the
    /// receipt only.
    pub(crate) async fn prepare_migration_stage(
        &self,
        plan: &ValidatedPlan,
        activation: &LedgerProtocolActivationV1,
        event_json: String,
    ) -> Result<()> {
        let (plan_id, predecessor) =
            plan.stage_pre_state(&self.storage, &activation.activation_id)?;
        let event: MetastoreEvent =
            serde_json::from_str(&event_json).map_err(|_| conflict("invalid event bytes"))?;
        let prepared = Prepared {
            version: 1,
            scope: BoundScope::from_authority_scope(self.storage.scope())?,
            plan_id: plan_id.into(),
            activation: activation.clone(),
            predecessor: predecessor.cloned(),
            target: MetastoreLedgerWatermark {
                sequence: event.sequence,
                event_id: event.event_id.clone(),
            },
            event_json,
        };
        self.validate_migration_stage(plan_id, &prepared, &event)?;
        self.require_migration_stage_activation(activation).await?;

        let path = format!("{}/prepared.json", checkpoint_prefix(plan_id)?);
        let bytes = encode(&prepared)?;
        if let Some(existing) = self.read_event_object(&path).await? {
            if existing != bytes {
                return Err(conflict("different prepared record already exists"));
            }
            return Ok(());
        }
        if self.migration_head().await?.watermark != prepared.predecessor
            || self
                .read_event_object(&event_path(&event.event_id))
                .await?
                .is_some()
        {
            return Err(conflict("expected predecessor or free event key changed"));
        }
        self.put_migration_checkpoint(&path, &bytes).await
    }

    /// Reopens a prepared step with the drain held across all in-flight writes.
    /// The caller must exclude activation and format transitions throughout.
    /// Exact settlement requires a matching intent. This path never claims one.
    pub(crate) async fn recover_migration_stage(
        &self,
        plan_id: &str,
    ) -> Result<MetastoreLedgerWatermark> {
        let prefix = checkpoint_prefix(plan_id)?;
        let bytes = self
            .read_event_object(&format!("{prefix}/prepared.json"))
            .await?
            .ok_or_else(|| conflict("missing prepared record"))?;
        let prepared: Prepared =
            serde_json::from_slice(&bytes).map_err(|_| conflict("invalid prepared record"))?;
        let event: MetastoreEvent = serde_json::from_str(&prepared.event_json)
            .map_err(|_| conflict("invalid event bytes"))?;
        self.validate_migration_stage(plan_id, &prepared, &event)?;
        self.require_migration_stage_activation(&prepared.activation)
            .await?;
        if let Some(predecessor) = &prepared.predecessor
            && self.read_reservation(predecessor.sequence).await?.as_ref()
                != Some(&predecessor.event_id)
        {
            return Err(conflict("expected predecessor changed"));
        }

        let path = format!("{prefix}/completed.json");
        let completion = encode(&Completed {
            version: 1,
            prepared_sha256: compute_manifest_hash(&bytes),
            successor: &prepared.target,
        })?;
        let existing = self.read_event_object(&path).await?;
        if existing
            .as_ref()
            .is_some_and(|stored| stored != &completion)
        {
            return Err(conflict("different completion record already exists"));
        }
        let candidate = Bytes::from(prepared.event_json);
        if existing.is_none() {
            self.settle_exact_slot(
                &prepared.activation,
                &event,
                &candidate,
                ExactSlotMode::RecoverStage,
            )
            .await?;
        }
        // Read the exact settled cut after any writes, including on a retry
        // that already has a completion record.
        let successor = self
            .settle_exact_slot(
                &prepared.activation,
                &event,
                &candidate,
                ExactSlotMode::ProveStage,
            )
            .await?;
        if existing.is_none() {
            self.put_migration_checkpoint(&path, &completion).await?;
        }
        Ok(successor)
    }

    fn validate_migration_stage(
        &self,
        plan_id: &str,
        prepared: &Prepared,
        event: &MetastoreEvent,
    ) -> Result<()> {
        self.validate_stage_event(prepared.predecessor.as_ref(), event)?;
        if prepared.version != 1
            || !prepared.scope.is(self.storage.scope())
            || prepared.plan_id != plan_id
            || prepared.target.sequence != event.sequence
            || prepared.target.event_id != event.event_id
        {
            return Err(conflict("invalid scope, stage event, or slot"));
        }
        Ok(())
    }

    fn validate_stage_event<'a>(
        &self,
        predecessor: Option<&MetastoreLedgerWatermark>,
        event: &'a MetastoreEvent,
    ) -> Result<&'a GrantRecord> {
        self.validate_event_scope(event)?;
        if predecessor.is_some_and(|w| w.sequence == 0 || w.event_id.is_empty())
            || predecessor.map_or(0, |w| w.sequence).checked_add(1) != Some(event.sequence)
            || event.event_id.trim().is_empty()
            || event.event_id.contains('/')
        {
            return Err(conflict("invalid scope, stage event, or slot"));
        }
        match &event.mutation {
            MetastoreMutation::GrantUpserted(grant)
                if grant.lifecycle_state == LifecycleState::Disabled =>
            {
                Ok(grant)
            }
            _ => Err(conflict("stage requires a disabled grant upsert")),
        }
    }

    async fn require_migration_stage_activation(
        &self,
        activation: &LedgerProtocolActivationV1,
    ) -> Result<()> {
        require_new_format_writes(&self.storage).await?;
        if require_ledger_protocol(&self.storage).await? != *activation {
            return Err(conflict("ledger protocol activation changed"));
        }
        Ok(())
    }

    async fn put_migration_checkpoint(&self, path: &str, bytes: &Bytes) -> Result<()> {
        match self.put_exact(path, bytes).await? {
            ExactPut::Created => Ok(()),
            ExactPut::Occupied(existing) if existing == *bytes => Ok(()),
            ExactPut::Occupied(_) => Err(conflict("different checkpoint record already exists")),
        }
    }
}
