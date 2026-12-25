//! Read-only operator report for one dropped managed Delta table.
//!
//! The report is advisory. Collecting it establishes neither retirement
//! eligibility nor deletion authority.

use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use arco_catalog::managed_delta::retirement::{
    HoldObservations, RetirementEvidence, RetirementEvidenceError, UnresolvedRetirementEvidence,
    collect_retirement_evidence,
};
use arco_catalog::managed_delta::{ManagedDeltaPlacement, ManagedDeltaStorage};
use arco_catalog::metastore::events::LifecycleState;
use arco_catalog::{CatalogAuthorityBindings, CatalogAuthorityKind, CatalogError};
use arco_core::storage::StorageBackend;
use arco_core::{AuthorityScope, EventId, ScopedStorage};
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::config::Config;
use crate::worker_pull_pilot::{WorkerPullPilot, validate_api_config};

const USAGE: &str = "arco-api managed-delta-retirement-evidence TENANT WORKSPACE DROP_EVENT_ID";

struct Inputs {
    bindings: CatalogAuthorityBindings,
    catalog: ScopedStorage,
    root: ManagedDeltaStorage,
}

#[derive(Serialize)]
struct EvidenceDocument<'a> {
    report: &'static str,
    report_version: u32,
    retirement_eligibility: &'static str,
    tenant_id: &'a str,
    workspace_id: &'a str,
    drop: CatalogRevision<'a>,
    observed_catalog: CatalogRevision<'a>,
    /// Verified allocation record. Its owner is the original one, not a current owner.
    recorded_placement: &'a ManagedDeltaPlacement,
    managed_root: ManagedRoot<'a>,
    evaluated_at: DateTime<Utc>,
    holds: Holds<'a>,
    unresolved: Vec<&'static str>,
}

#[derive(Serialize)]
struct CatalogRevision<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    event_id: Option<EventId>,
    snapshot_version: u64,
    manifest_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    manifest_hash: Option<&'a str>,
}

#[derive(Serialize)]
struct ManagedRoot<'a> {
    observed_state: LifecycleState,
    governance_watermark: &'a str,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Holds<'a> {
    SeparateStorage,
    Incomplete,
    ObservedAtRetentionRevision {
        retention_revision: &'a str,
        active: Vec<Hold<'a>>,
    },
}

#[derive(Serialize)]
struct Hold<'a> {
    pin_id: &'a str,
    observed_retained_until: DateTime<Utc>,
}

/// Runs the command with the deployment's environment configuration.
///
/// A successful exit means only that the report was collected.
///
/// # Errors
/// Returns usage, configuration, storage and evidence refusals before writing any output.
pub async fn run(args: impl Iterator<Item = String>) -> Result<ExitCode> {
    let args: Vec<_> = args.collect();
    if args.as_slice() == ["--help"] {
        writeln!(
            io::stdout().lock(),
            "{USAGE}\n\nRead-only evidence for one table drop under Legacy catalog authority and the configured ARCO_MANAGED_DELTA_ROOT.\nA successful exit means the report was collected, never eligibility for retirement or deletion.\nThe report contains storage locations, the original owner and a provisioning fingerprint. Handle it as sensitive."
        )?;
        return Ok(ExitCode::SUCCESS);
    }
    let [tenant, workspace, event] = args.as_slice() else {
        bail!("usage: {USAGE}");
    };
    ensure!(
        !tenant.starts_with('-') && !workspace.starts_with('-'),
        "usage: {USAGE}"
    );
    let event = event
        .parse::<EventId>()
        .ok()
        .filter(|id| id.to_string() == *event)
        .context("DROP_EVENT_ID must be a canonical catalog event ULID")?;
    let config = Config::from_env().map_err(|_| withheld("API environment configuration"))?;
    let inputs = open(&config, tenant, workspace, arco_storage::from_bucket)?;
    let report = report(&inputs, event, Utc::now()).await?;
    io::stdout().lock().write_all(&report)?;
    Ok(ExitCode::SUCCESS)
}

/// Binds the same catalog and analytical storage the server binds, without starting it.
///
/// Scope, authority and both storage references are checked before an adapter opens.
fn open(
    config: &Config,
    tenant: &str,
    workspace: &str,
    open_bucket: impl Fn(&str) -> arco_core::Result<Arc<dyn StorageBackend>>,
) -> Result<Inputs> {
    let bindings = config
        .catalog_authority_bindings()
        .map_err(|_| withheld("catalog authority binding"))?;
    let scope = AuthorityScope::workspace(tenant, workspace)
        .map_err(|_| withheld("TENANT and WORKSPACE scope"))?;
    if bindings.resolve_root(tenant, scope.root()) != CatalogAuthorityKind::Legacy {
        return Err(refusal(RetirementEvidenceError::UnsupportedAuthority));
    }
    let bucket = config
        .storage
        .bucket
        .as_deref()
        .context("retirement evidence requires ARCO_STORAGE_BUCKET")?;
    let root = config
        .storage
        .managed_delta_root
        .as_deref()
        .context("retirement evidence requires ARCO_MANAGED_DELTA_ROOT")?;
    if config.worker_pull_pilot_path.is_some() {
        validate_api_config(config).map_err(|_| withheld("worker-pull pilot"))?;
    }
    arco_storage::provider_for_bucket(bucket).map_err(|_| withheld("ARCO_STORAGE_BUCKET"))?;
    // Opening the managed root parses it first, so a malformed root opens neither adapter.
    let root = ManagedDeltaStorage::open(root, &open_bucket)
        .map_err(|_| withheld("ARCO_MANAGED_DELTA_ROOT"))?;
    let backend = open_bucket(bucket).map_err(|_| withheld("ARCO_STORAGE_BUCKET"))?;
    let backend = match config.worker_pull_pilot_path.as_deref() {
        // The pilot file can place the whole catalog under a storage prefix.
        Some(path) => {
            WorkerPullPilot::load(path, backend, config)
                .map_err(|_| withheld("worker-pull pilot"))?
                .0
        }
        None => backend,
    };
    let catalog = ScopedStorage::new(backend, tenant, workspace)
        .map_err(|_| withheld("TENANT and WORKSPACE scope"))?;
    Ok(Inputs {
        bindings,
        catalog,
        root,
    })
}

/// Names the failed initialization stage. The dropped error can quote configuration values,
/// file paths or storage locations.
fn withheld(stage: &str) -> anyhow::Error {
    anyhow!("retirement evidence refused: {stage} is invalid or unavailable (details withheld)")
}

/// Collects and fully serializes the report, so a refusal leaves no partial output.
async fn report(inputs: &Inputs, event: EventId, at: DateTime<Utc>) -> Result<Vec<u8>> {
    let evidence =
        collect_retirement_evidence(&inputs.bindings, &inputs.catalog, &inputs.root, event, at)
            .await
            .map_err(refusal)?;
    let mut bytes = serde_json::to_vec_pretty(&render(&evidence)?)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn render(evidence: &RetirementEvidence) -> Result<EvidenceDocument<'_>> {
    let holds = match &evidence.holds {
        HoldObservations::SeparateStorage => Holds::SeparateStorage,
        HoldObservations::Incomplete => Holds::Incomplete,
        HoldObservations::AtRetentionRevision { revision, active } => {
            Holds::ObservedAtRetentionRevision {
                retention_revision: revision,
                active: active
                    .iter()
                    .map(|hold| Hold {
                        pin_id: &hold.pin_id,
                        observed_retained_until: hold.retained_until,
                    })
                    .collect(),
            }
        }
        _ => bail!("unsupported hold observation"),
    };
    let unresolved = evidence
        .unresolved()
        .into_iter()
        .map(|question| {
            Ok(match question {
                UnresolvedRetirementEvidence::AnalyticalReadersAndWriters => {
                    "analytical_readers_and_writers_not_drained"
                }
                UnresolvedRetirementEvidence::OutstandingVendedAccess => {
                    "outstanding_vended_access_not_accounted_for"
                }
                UnresolvedRetirementEvidence::RollbackAndRestoreWindow => {
                    "rollback_and_restore_protection_not_established"
                }
                UnresolvedRetirementEvidence::NoDeletionAuthority => "no_deletion_authority",
                _ => bail!("unsupported unresolved obligation"),
            })
        })
        .collect::<Result<_>>()?;
    Ok(EvidenceDocument {
        report: "managed_delta_retirement_evidence",
        report_version: 1,
        retirement_eligibility: "not_assessed",
        tenant_id: &evidence.tenant_id,
        workspace_id: &evidence.workspace_id,
        drop: CatalogRevision {
            event_id: Some(evidence.drop_event_id),
            snapshot_version: evidence.drop_snapshot_version,
            manifest_id: &evidence.drop_manifest_id,
            manifest_hash: None,
        },
        observed_catalog: CatalogRevision {
            event_id: None,
            snapshot_version: evidence.catalog_snapshot_version,
            manifest_id: &evidence.catalog_manifest_id,
            manifest_hash: Some(&evidence.catalog_manifest_hash),
        },
        recorded_placement: &evidence.placement,
        managed_root: ManagedRoot {
            observed_state: evidence.root_state,
            governance_watermark: &evidence.governance_watermark,
        },
        evaluated_at: evidence.evaluated_at,
        holds,
        unresolved,
    })
}

/// Keeps nested catalog errors, which can name storage keys, out of the operator's logs.
#[allow(
    clippy::needless_pass_by_value,
    reason = "used directly as a map_err function"
)]
fn refusal(error: RetirementEvidenceError) -> anyhow::Error {
    let (message, source) = match &error {
        RetirementEvidenceError::WitnessUnavailable(source) => {
            ("selected drop witness unavailable", source)
        }
        RetirementEvidenceError::PriorSnapshot(source) => {
            ("pre-drop catalog snapshot unavailable or invalid", source)
        }
        RetirementEvidenceError::Catalog(source) => (
            "catalog or storage-governance metadata unavailable or invalid",
            source,
        ),
        error => return anyhow!("retirement evidence refused: {error}"),
    };
    let kind = match source {
        CatalogError::NotFound { .. } => "not found",
        CatalogError::Storage { .. } => "storage error",
        CatalogError::PreconditionFailed { .. } => "precondition failed",
        _ => "validation failed",
    };
    anyhow!("retirement evidence refused: {message} ({kind})")
}

#[cfg(test)]
mod tests;
