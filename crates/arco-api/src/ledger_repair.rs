//! Offline ADR-045 ledger repair. The storage credentials authorize the operator.

use std::io::{self, Write};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use arco_catalog::metastore::ledger::{MetastoreLedger, MetastoreLedgerSlotRepairOutcome};
use arco_core::{ControlPlaneScope, ScopedStorage};

const USAGE: &str = "arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR [--metastore ID]";

/// Runs repair with the operator credentials configured for the storage bucket.
pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nOffline repair requires an active protocol record. P3a cannot activate or retire a scope (P3d cutover), or recover a pre-marker orphan (P3b bootstrap). OPERATOR is a self-declared audit label. Storage credentials authorize repair."
        )?;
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
        ScopedStorage::new_metastore_scoped(backend, &scope)?
    } else {
        ScopedStorage::new(backend, tenant, workspace)?
    };
    let report = MetastoreLedger::new(storage)?
        .repair_slots(operator)
        .await
        .map_err(|error| match error {
            arco_catalog::CatalogError::AuditUnavailable => {
                anyhow::Error::new(error).context("audit_unavailable")
            }
            other => other.into(),
        })?;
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
    use std::sync::Arc;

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
        let ledger = MetastoreLedger::new(storage.clone())?;
        let error = ledger
            .repair_slots("operator")
            .await
            .err()
            .context("audit failure must stop repair")?;
        assert!(matches!(
            error,
            arco_catalog::CatalogError::AuditUnavailable
        ));
        let mut after = backend.paths();
        after.sort();
        before.sort();
        assert_eq!(before, after);
        backend.clear_failures();
        let report = ledger.repair_slots("operator").await?;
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
        backend.inject_failure("tenant=acme/workspace=ws/decision-audit/v1/outcomes/");
        let retry = ledger.repair_slots("operator").await?;
        assert_eq!(retry.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
        assert!(retry.actions.is_empty());
        backend.clear_failures();
        assert_eq!(storage.list("decision-audit/v1/attempts/").await?.len(), 2);
        assert_eq!(storage.list("decision-audit/v1/outcomes/").await?.len(), 1);
        Ok(())
    }
}
