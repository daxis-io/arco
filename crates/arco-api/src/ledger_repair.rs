//! Offline ADR-045 ledger repair. The storage credentials authorize the operator.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use arco_catalog::catalog_authority::CatalogAuthorityBindings;
use arco_catalog::metastore::ledger::{
    MetastoreLedger, MetastoreLedgerSlotRepair, MetastoreLedgerSlotRepairOutcome,
    MetastoreLedgerSlotState, MetastoreLedgerWatermark,
};
use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
use arco_core::{ControlPlaneScope, ScopedStorage};

use arco_api::config::Config;
use arco_api::indexed_permissions::PermissionPublisher;

const USAGE: &str = "arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR [--metastore ID]
arco-api metastore-ledger-repair TENANT WORKSPACE OPERATOR --reconcile-table-securables MAX_EVENTS";

#[derive(Clone, Copy)]
enum Mode<'a> {
    Repair { metastore: Option<&'a str> },
    ReconcileTableSecurables { max_events: usize },
}

fn parse_args(args: &[String]) -> Result<(&str, &str, &str, Mode<'_>)> {
    let (tenant, workspace, operator, mode) = match args {
        [tenant, workspace, operator] => (
            tenant,
            workspace,
            operator,
            Mode::Repair { metastore: None },
        ),
        [tenant, workspace, operator, flag, id] if flag == "--metastore" => (
            tenant,
            workspace,
            operator,
            Mode::Repair {
                metastore: Some(id),
            },
        ),
        [tenant, workspace, operator, flag, limit] if flag == "--reconcile-table-securables" => {
            let max_events = limit.parse().context("MAX_EVENTS must be an integer")?;
            (
                tenant,
                workspace,
                operator,
                Mode::ReconcileTableSecurables { max_events },
            )
        }
        _ => bail!("usage: {USAGE}"),
    };
    if operator.trim().is_empty() {
        bail!("an operator identity is required");
    }
    Ok((tenant, workspace, operator, mode))
}

/// Runs repair with the operator credentials configured for the storage bucket.
pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nOffline repair requires an active protocol record. P3a cannot activate or retire a scope (P3d cutover), or recover a pre-marker orphan (P3b bootstrap). OPERATOR is a self-declared audit label. Storage credentials authorize repair.
The reconciliation mode processes 1 to 32 selected legacy workspace-alias events per invocation. It repairs witnessed drops and projection publication. Parquet registrations are deferred pending the format transition contract."
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let (tenant, workspace, operator, mode) = parse_args(&args)?;
    let bucket =
        std::env::var("ARCO_STORAGE_BUCKET").context("repair requires ARCO_STORAGE_BUCKET")?;
    let backend = arco_storage::from_bucket(&bucket)?;
    let publisher = match mode {
        Mode::Repair { metastore: None } => {
            PermissionPublisher::from_env(tenant, workspace, &bucket, &backend).await?
        }
        _ => None,
    };
    let storage = if let Mode::Repair {
        metastore: Some(id),
    } = mode
    {
        let scope = ControlPlaneScope::new(tenant, workspace, id)?;
        ScopedStorage::new_metastore_scoped(backend, &scope)?
    } else {
        ScopedStorage::new(backend, tenant, workspace)?
    };
    let bindings = match mode {
        Mode::ReconcileTableSecurables { .. } => {
            Config::from_env()?.catalog_authority_bindings()?
        }
        Mode::Repair { .. } => CatalogAuthorityBindings::default(),
    };
    let (exit, report) =
        run_scoped(&storage, &bindings, operator, mode, publisher.as_ref()).await?;
    serde_json::to_writer_pretty(io::stdout().lock(), &report)?;
    writeln!(io::stdout().lock())?;
    Ok(exit)
}

/// Every entry that the repair decided or settled, and the last ones it saw before
/// and after. HEAD must cover all of them before the command succeeds.
///
/// Settling a no-op that an earlier run left is not an action of the report, so
/// the landed slots from before the repair count as well, up to the first gap.
///
/// # Errors
/// Refuses two entries for one slot: the ledger was replaced during the repair.
fn repaired_entries(report: &MetastoreLedgerSlotRepair) -> Result<Vec<MetastoreLedgerWatermark>> {
    let decided = report
        .actions
        .iter()
        .map(|action| (action.sequence, &action.event_id));
    let seen = [&report.before, &report.after]
        .into_iter()
        .filter_map(|head| head.watermark.as_ref())
        .map(|entry| (entry.sequence, &entry.event_id));
    let settled = report.before.watermark.as_ref().map_or(0, |w| w.sequence);
    let landed = (settled.saturating_add(1)..)
        .zip(&report.before.slots)
        .take_while(|(next, slot)| slot.sequence == *next)
        .filter(|(_, slot)| {
            matches!(
                slot.state,
                MetastoreLedgerSlotState::Committed | MetastoreLedgerSlotState::Aborted
            )
        })
        .map(|(sequence, slot)| (sequence, &slot.event_id));
    let mut entries = BTreeMap::new();
    for (sequence, event_id) in decided.chain(landed).chain(seen) {
        let first = *entries.entry(sequence).or_insert(event_id);
        if first != event_id {
            bail!(
                "the ledger was replaced during the repair: slot {sequence} had event {first} and \
                 then {event_id}. Stop every writer and check the ledger before another repair"
            );
        }
    }
    Ok(entries
        .into_iter()
        .map(|(sequence, event_id)| MetastoreLedgerWatermark {
            event_id: event_id.clone(),
            sequence,
        })
        .collect())
}

/// Names the entries, because another run does not know them.
fn unconfirmed(required: &[MetastoreLedgerWatermark]) -> String {
    let entries: Vec<_> = required
        .iter()
        .map(|entry| format!("{} ({})", entry.sequence, entry.event_id))
        .collect();
    format!(
        "the ledger was repaired, but the publication of its entries could not be confirmed, so \
         they may or may not be in effect. Before you run the repair again, check that the \
         ledger still has these slots and events: {}",
        entries.join(", ")
    )
}

async fn run_scoped(
    storage: &ScopedStorage,
    bindings: &CatalogAuthorityBindings,
    operator: &str,
    mode: Mode<'_>,
    publisher: Option<&PermissionPublisher>,
) -> Result<(ExitCode, serde_json::Value)> {
    if let Mode::ReconcileTableSecurables { max_events } = mode {
        let report = deliver_selected_table_securables(storage, bindings, max_events).await?;
        return Ok((ExitCode::SUCCESS, serde_json::to_value(report)?));
    }
    let mut ledger = MetastoreLedger::new(storage.clone())?;
    if publisher.is_some() {
        ledger = ledger.published_by_caller();
    }
    let report = ledger
        .repair_slots(operator)
        .await
        .map_err(|error| match error {
            arco_catalog::CatalogError::AuditUnavailable => {
                anyhow::Error::new(error).context("audit_unavailable")
            }
            other => other.into(),
        })?;
    let exit = if report.outcome == MetastoreLedgerSlotRepairOutcome::Resolved {
        if let Some(publisher) = publisher {
            let required = repaired_entries(&report)?;
            publisher
                .publish_with(&required)
                .await
                .with_context(|| unconfirmed(&required))?;
        }
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    };
    Ok((exit, serde_json::to_value(report)?))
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

#[cfg(test)]
mod table_securable_tests;

#[cfg(all(test, feature = "experimental-indexed-catalog"))]
mod indexed_tests;
