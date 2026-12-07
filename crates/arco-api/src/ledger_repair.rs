//! Offline ADR-045 ledger repair. The storage credentials authorize the operator.

use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arco_catalog::metastore::ledger::{
    MetastoreLedger, MetastoreLedgerSlotRepair, MetastoreLedgerSlotRepairOutcome,
};
use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DurableAuditSink,
};
use arco_core::storage::StorageBackend;
use arco_core::{ControlPlaneScope, ScopedStorage};

const USAGE: &str = "arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR [--metastore ID]";

/// Runs repair with the operator credentials configured for the storage bucket.
pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    if args.as_slice() == ["--help"] {
        writeln!(io::stdout().lock(), "{USAGE}")?;
        return Ok(ExitCode::SUCCESS);
    }
    let (tenant, workspace, operator, metastore) = match args.as_slice() {
        [tenant, workspace, operator] => (tenant, workspace, operator, None),
        [tenant, workspace, operator, flag, id] if flag == "--metastore" => {
            (tenant, workspace, operator, Some(id))
        }
        _ => bail!("usage: {USAGE}"),
    };
    if operator.trim().is_empty() {
        bail!("an operator identity is required");
    }
    let bucket =
        std::env::var("ARCO_STORAGE_BUCKET").context("repair requires ARCO_STORAGE_BUCKET")?;
    let backend = arco_storage::from_bucket(&bucket)?;
    let storage = if let Some(id) = metastore {
        let scope = ControlPlaneScope::new(tenant, workspace, id)?;
        ScopedStorage::new_metastore_scoped(Arc::clone(&backend), &scope)?
    } else {
        ScopedStorage::new(Arc::clone(&backend), tenant, workspace)?
    };
    let report = repair(backend, storage, operator).await?;
    serde_json::to_writer_pretty(io::stdout().lock(), &report)?;
    writeln!(io::stdout().lock())?;
    Ok(
        if report.outcome == MetastoreLedgerSlotRepairOutcome::Resolved {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        },
    )
}

async fn repair(
    backend: Arc<dyn StorageBackend>,
    storage: ScopedStorage,
    operator: &str,
) -> Result<MetastoreLedgerSlotRepair> {
    let scope = DecisionAuditScope::new(storage.scope());
    let ledger = MetastoreLedger::new(storage)?;
    let head = ledger.inspect_head().await?;
    let attempt = DecisionAuditRecord::new(
        DecisionAuditKind::Attempt,
        DecisionAuditFields {
            scope,
            request_id: ulid::Ulid::new().to_string(),
            principal: operator.into(),
            securable: "metastore".into(),
            privilege: "MANAGE".into(),
            reason: "offline_ledger_repair".into(),
            allow_via: None,
            watermark: head
                .watermark
                .map_or_else(|| "empty".into(), |w| w.event_id),
            identity_cut: None,
            operation: "metastore-ledger-repair".into(),
        },
    );
    let sink = DurableAuditSink::new(backend);
    sink.submit(DecisionAuditClass::A, &attempt)
        .await
        .context("audit_unavailable")?;
    let report = ledger.repair_slots().await;
    let outcome = match &report {
        Ok(report) if report.outcome == MetastoreLedgerSlotRepairOutcome::Resolved => {
            Some(DecisionAuditOutcome::Committed)
        }
        Ok(_) => Some(DecisionAuditOutcome::Conflict),
        Err(arco_catalog::CatalogError::RequestFailed { .. }) => Some(DecisionAuditOutcome::Failed),
        // A storage error may hide a partial repair. Leave the attempt unknown.
        Err(_) => None,
    };
    if let Some(outcome) = outcome
        && let Err(error) = sink.record_outcome(&attempt, outcome).await
    {
        let _ = writeln!(
            io::stderr().lock(),
            "repair audit outcome for {}: {error}",
            attempt.id()
        );
    }
    Ok(report?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::authz::formats::{
        FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
    };
    use arco_catalog::metastore::ledger::protocol::{
        LedgerDrainAttestation, activate_ledger_protocol,
    };
    use arco_core::storage::WritePrecondition;
    use arco_test_utils::storage::TracingMemoryBackend;

    #[tokio::test]
    async fn repair_requires_a_durable_attempt_before_resolving_the_slot() -> Result<()> {
        let backend = Arc::new(TracingMemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), "acme", "ws")?;
        activate_ledger_protocol(
            &storage,
            LedgerDrainAttestation {
                attested_by: "operator".into(),
                deployment_id: "d1".into(),
                statement: "writers drained".into(),
                attested_at_ms: 1,
            },
        )
        .await?;
        storage
            .put_raw(
                "ledger/metastore-sequences/00000000000000000001.event_id",
                "orphan".into(),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "drained".into(),
                attested_at_ms: 1,
            },
        )?;
        publish_format_marker(&storage, &marker).await?;
        let mut before = backend.paths();
        backend.inject_failure("tenant=acme/workspace=ws/decision-audit/v1/attempts/");
        let error = repair(backend.clone(), storage.clone(), "operator")
            .await
            .err()
            .context("audit failure must stop repair")?;
        assert!(matches!(
            error.downcast_ref::<arco_core::Error>(),
            Some(arco_core::Error::AuditUnavailable)
        ));
        let mut after = backend.paths();
        after.sort();
        before.sort();
        assert_eq!(before, after);
        backend.clear_failures();
        let report = repair(backend, storage.clone(), "operator").await?;
        assert!(matches!(
            report.outcome,
            MetastoreLedgerSlotRepairOutcome::Resolved
        ));
        assert!(
            storage
                .head_raw("ledger/metastore/orphan.json")
                .await?
                .is_some()
        );
        let attempts = storage.list("decision-audit/v1/attempts/").await?;
        let [path] = attempts.as_slice() else {
            bail!("expected one acknowledged attempt")
        };
        let record: serde_json::Value =
            serde_json::from_slice(&storage.get_raw(path.as_str()).await?)?;
        let id = record
            .pointer("/0/id")
            .and_then(serde_json::Value::as_str)
            .context("attempt ID")?;
        let outcome = storage
            .get_raw(&format!("decision-audit/v1/outcomes/{id}.json"))
            .await?;
        let outcome: serde_json::Value = serde_json::from_slice(&outcome)?;
        assert_eq!(
            outcome
                .pointer("/kind/outcome/attempt_id")
                .and_then(serde_json::Value::as_str),
            Some(id)
        );
        assert_eq!(
            outcome
                .pointer("/kind/outcome/result")
                .and_then(serde_json::Value::as_str),
            Some("committed")
        );
        Ok(())
    }
}
