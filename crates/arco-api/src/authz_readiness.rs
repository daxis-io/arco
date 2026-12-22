//! ADR-045 stage 2 evidence for the Legacy workspace-alias pilot.
//!
//! The audit probe uses the catalog backend's scoped diagnostic prefix. A future
//! caller needs create, read, and delete access there. The sink deletes only
//! after an exact read-back. Failed read-back or deletion can leave a probe
//! object, which audit readers skip and the existing retention sweep can expire.

use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Result, bail, ensure};
use arco_api::config::Config;
use arco_catalog::CatalogError;
use arco_catalog::catalog_authority::CatalogAuthorityKind;
use arco_catalog::metastore::ledger::{MetastoreLedger, protocol::LedgerProtocolActivationV1};
use arco_core::audit::{DecisionAuditScope, DurableAuditSink};
use arco_core::{AuthorityScope, BoundScope, ScopedStorage};
use arco_storage_gcs::GcsStorageBackend;
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::authz_deployment::{ExpectedGeneration, ReviewedDeployment, VerifiedDeployment};

const USAGE: &str = "arco-api authz-readiness --cutover-eligibility TENANT WORKSPACE";

/// An activation and its platform binding, independently authenticated by the offline caller.
struct TrustedActivation<'a> {
    record: &'a LedgerProtocolActivationV1,
    allocation_id: Uuid,
    deployment: ExpectedGeneration,
}

struct TrustedInputs<'a> {
    config: &'a Config,
    reviewed: &'a ReviewedDeployment,
    activation: TrustedActivation<'a>,
    registry: &'a GcsStorageBackend,
    catalog: Arc<GcsStorageBackend>,
}

#[derive(Debug, Serialize)]
struct Eligibility {
    eligible: bool,
    authority: &'static str,
    observed_at_ms: i64,
    scope: BoundScope,
    allocation_id: Uuid,
    deployment_attempt: Uuid,
    deployment_generation: Uuid,
    registry_revision_sha256: String,
    activation_id: String,
    receipt_id: String,
    watermark: Watermark,
}

#[derive(Debug, Serialize)]
struct Watermark {
    sequence: u64,
    event_id_sha256: String,
}

async fn assess(
    scope: &AuthorityScope,
    trusted: Option<&TrustedInputs<'_>>,
) -> Result<Eligibility> {
    let Some(trusted) = trusted else {
        bail!("cutover_platform_activation_unproven");
    };
    let workspace = scope
        .workspace_id()
        .ok_or_else(|| anyhow::anyhow!("cutover_scope_unsupported"))?;
    let storage = ScopedStorage::new(trusted.catalog.clone(), scope.tenant_id(), workspace)
        .map_err(|_| anyhow::anyhow!("cutover_scope_unsupported"))?;
    assess_with(trusted.config, storage, &trusted.activation, async || {
        trusted
            .reviewed
            .verify(
                scope,
                trusted.activation.deployment,
                trusted.registry,
                &trusted.catalog,
            )
            .await
    })
    .await
}

async fn assess_with<'a>(
    config: &Config,
    storage: ScopedStorage,
    activation: &TrustedActivation<'_>,
    verify_deployment: impl AsyncFn() -> Result<VerifiedDeployment<'a>>,
) -> Result<Eligibility> {
    let scope = storage.scope().clone();
    ensure!(
        scope.workspace_id().is_some()
            && activation.record.scope.is(&scope)
            && config
                .catalog_authority_bindings()
                .is_ok_and(
                    |bindings| bindings.resolve_root(scope.tenant_id(), scope.root())
                        == CatalogAuthorityKind::Legacy
                ),
        "cutover_scope_unsupported"
    );
    ensure!(!config.debug, "cutover_identity_invalid");
    let identity = config.jwt.validate_cutover_identity()?;

    let before_deployment = verify_deployment()
        .await
        .map_err(|_| anyhow::anyhow!("cutover_deployment_unproven"))?;
    ensure!(
        before_deployment.allocation().tenant == scope.tenant_id()
            && Some(before_deployment.allocation().workspace.as_str()) == scope.workspace_id(),
        "cutover_scope_unsupported"
    );
    ensure!(
        config.storage.bucket.as_deref()
            == Some(before_deployment.allocation().storage_bucket.as_str()),
        "cutover_catalog_storage_mismatch"
    );
    ensure!(
        before_deployment.allocation().operation_id == activation.allocation_id
            && before_deployment.deployment() == activation.deployment,
        "cutover_activation_deployment_mismatch"
    );
    let sink = DurableAuditSink::new(storage.backend().clone());
    let ledger = MetastoreLedger::new(storage)?;
    let before = ledger
        .observe_cutover_ledger(activation.record, &identity)
        .await
        .map_err(ledger_refusal)?;
    sink.probe(&DecisionAuditScope::new(&scope))
        .await
        .map_err(|_| anyhow::anyhow!("cutover_audit_probe_failed"))?;
    let after = ledger
        .observe_cutover_ledger(activation.record, &identity)
        .await
        .map_err(|_| anyhow::anyhow!("cutover_evidence_changed"))?;
    let after_deployment = verify_deployment()
        .await
        .map_err(|_| anyhow::anyhow!("cutover_evidence_changed"))?;
    ensure!(
        before == after
            && before_deployment.registry_version().as_str()
                == after_deployment.registry_version().as_str()
            && before_deployment.allocation() == after_deployment.allocation()
            && before_deployment.identity_sha256() == after_deployment.identity_sha256()
            && before_deployment.deployment() == after_deployment.deployment(),
        "cutover_evidence_changed"
    );
    Ok(Eligibility {
        eligible: true,
        authority: "none",
        observed_at_ms: chrono::Utc::now().timestamp_millis(),
        scope: BoundScope::from_authority_scope(&scope)?,
        allocation_id: after_deployment.allocation().operation_id,
        deployment_attempt: after_deployment.deployment().attempt_id,
        deployment_generation: after_deployment.deployment().generation,
        registry_revision_sha256: hex::encode(Sha256::digest(
            after_deployment.registry_version().as_str().as_bytes(),
        )),
        activation_id: activation.record.activation_id.clone(),
        receipt_id: after.receipt_id,
        watermark: Watermark {
            sequence: after.watermark.sequence,
            event_id_sha256: hex::encode(Sha256::digest(after.watermark.event_id.as_bytes())),
        },
    })
}

fn ledger_refusal(error: CatalogError) -> anyhow::Error {
    // Only forward fixed refusals. Other ledger errors may contain object keys or identity data.
    if let CatalogError::PreconditionFailed { message } = error
        && matches!(
            message.as_str(),
            "cutover_activation_unproven"
                | "cutover_head_unsettled"
                | "cutover_requires_ordinary_pre_marker_scope"
                | "cutover_bootstrap_receipt_missing"
                | "bootstrap_receipt_mismatch"
                | "cutover_bootstrap_receipt_incomplete"
                | "cutover_bootstrap_identity_missing"
                | "cutover_bootstrap_identity_mismatch"
                | "cutover_bootstrap_audit_incomplete"
        )
    {
        return anyhow::Error::msg(message);
    }
    anyhow::anyhow!("cutover_ledger_or_bootstrap_unproven")
}

pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args = args.collect::<Vec<_>>();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nPoint-in-time evidence for the Legacy workspace-alias pilot. Requires independently trusted platform activation evidence."
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let [flag, tenant, workspace] = args.as_slice() else {
        bail!("usage: {USAGE}");
    };
    ensure!(
        flag == "--cutover-eligibility" && !tenant.starts_with('-') && !workspace.starts_with('-'),
        "usage: {USAGE}"
    );
    let scope = AuthorityScope::workspace(tenant, workspace)?;
    // Startup configuration and registry observations alone cannot authenticate a drain.
    let report = assess(&scope, None).await?;
    let mut out = io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &report)?;
    writeln!(out)?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests;
