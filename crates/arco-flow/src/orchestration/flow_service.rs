//! Helpers for flow controller services.
//!
//! Flow controller services (dispatcher, sweeper, automation) operate by:
//! 1. Reading Parquet projections (via [`crate::orchestration::compactor::MicroCompactor::load_state`])
//! 2. Reconciling via stateless controllers
//! 3. Appending orchestration events to the ledger
//! 4. Triggering micro-compaction so Parquet projections stay fresh
//!
//! Without step (4), services will repeatedly make decisions from stale projections
//! and spam the ledger with duplicate acknowledgement events (e.g., `DispatchEnqueued`).
//!
//! [`orchestration_ledger_freshness`](crate::orchestration::flow_service::orchestration_ledger_freshness)
//! lets the sweeper show, with one exact-key read, that no acquisition of the
//! orchestration compaction lock has started since the last visible publish.
//! That is an epoch comparison, not proof that every durable event is folded.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arco_core::ScopedStorage;
use arco_core::lock::{DEFAULT_LOCK_TTL, DistributedLock};
use arco_core::orchestration_compaction::OrchestrationCompactionResponse;
use arco_core::storage::StorageBackend;

use crate::compaction_client::{
    compact_orchestration_events_fenced_requiring, publish_fenced_compaction,
    refresh_remote_lease_expiry,
};
use crate::error::{Result, WorkspaceRefusal};
use crate::orchestration::LedgerWriter;
use crate::orchestration::compactor::manifest::OrchestrationManifest;
use crate::orchestration::compactor::protection::Admission;
use crate::orchestration::compactor::{
    CompactionVisibility, FoldState, LEASE_EXPIRY_V1, MicroCompactor, manifest_supports,
};
use crate::orchestration::controllers::LedgerFreshness;
use crate::orchestration::events::OrchestrationEvent;
use crate::orchestration::fold_capabilities;
use crate::orchestration_compaction_lock_path;

static NEXT_REFRESH: AtomicU64 = AtomicU64::new(0);

/// The tenant, the workspace and the compactor URL of a remote refresh.
type RefreshTarget = (String, String, String);

/// Why a refresh was refused, with the words of the refusal.
type RefusedRefresh = (WorkspaceRefusal, String);

/// Refused refreshes, with the end of the wait.
static REFUSED_REFRESHES: std::sync::Mutex<BTreeMap<RefreshTarget, (Instant, RefusedRefresh)>> =
    std::sync::Mutex::new(BTreeMap::new());

/// How long a refusal answers for the compactor.
const REFUSED_REFRESH_WAIT: Duration = Duration::from_mins(1);

/// Ends the message of a refusal that no request was sent for.
const REPEATED_REFUSAL: &str =
    " (repeated from a refusal in the last minute; the compactor was not asked again)";

/// Returns the refusal that still counts for `target` at `now`, for the same
/// reason as the first one. Its words say that it is a repeated one. A fresh
/// refusal does not have them.
fn remembered_refusal(target: &RefreshTarget, now: Instant) -> Option<crate::error::Error> {
    let mut refusals = REFUSED_REFRESHES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    refusals.retain(|_, (until, _)| now < *until);
    let remembered = refusals.get(target).map(|(_, refused)| refused.clone());
    drop(refusals);
    remembered.map(|(refusal, message)| refusal.error(format!("{message}{REPEATED_REFUSAL}")))
}

fn remember_refusal(target: RefreshTarget, now: Instant, refused: RefusedRefresh) {
    REFUSED_REFRESHES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(target, (now + REFUSED_REFRESH_WAIT, refused));
}

/// Builds the canonical orchestration compaction lock.
///
/// The lock is built over the unscoped backend, so one record serves every
/// tenant and workspace in the bucket. Appenders hold it around append and
/// compaction, the compactor fences publication on its sequence, and the
/// freshness witness reads it. The record also keeps, per workspace, the last
/// acquisition that may have appended. No decision reads that.
fn orchestration_compaction_lock(storage: &ScopedStorage) -> DistributedLock<dyn StorageBackend> {
    let lock_path = orchestration_compaction_lock_path();
    DistributedLock::new(storage.backend().clone(), lock_path)
        .with_workspace_appends(storage.tenant_id(), storage.workspace_id())
}

/// Response header in which the compactor says how a lease expiry refresh ended.
pub const LEASE_EXPIRY_REFRESH_HEADER: &str = "x-arco-lease-expiry-refresh";

/// How a lease expiry refresh ended on the compactor.
///
/// A code names the step, not the cause. It is for logs and operators, and no
/// code may decide what a caller does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseExpiryRefresh {
    /// This compactor is not configured as ready. It read and wrote nothing.
    Disabled,
    /// The selected manifest already has the marker.
    AlreadySelected,
    /// The marker was published and is visible.
    Published,
    /// The workspace uses worker pull, which has no refresh.
    WorkerPull,
    /// The selected manifest could not be loaded.
    LoadFailed,
    /// Every attempt to take the compaction lock found it held or lost it to
    /// another writer. The holder can have changed between attempts.
    LockContended,
    /// Taking the compaction lock failed for any other reason: storage refused
    /// or failed a request, the lock record could not be read or written as
    /// JSON, or its fencing sequence is used up.
    LockFailed,
    /// The lock was taken, and the publication returned an error. It may still
    /// have become visible.
    PublishUnconfirmed,
    /// The publication was stored and did not become visible.
    NotVisible,
}

impl LeaseExpiryRefresh {
    /// Every code.
    pub const ALL: [Self; 9] = [
        Self::Disabled,
        Self::AlreadySelected,
        Self::Published,
        Self::WorkerPull,
        Self::LoadFailed,
        Self::LockContended,
        Self::LockFailed,
        Self::PublishUnconfirmed,
        Self::NotVisible,
    ];

    /// The value sent in [`LEASE_EXPIRY_REFRESH_HEADER`].
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::AlreadySelected => "already_selected",
            Self::Published => "published",
            Self::WorkerPull => "worker_pull",
            Self::LoadFailed => "load_failed",
            Self::LockContended => "lock_contended",
            Self::LockFailed => "lock_failed",
            Self::PublishUnconfirmed => "publish_unconfirmed",
            Self::NotVisible => "not_visible",
        }
    }

    /// Every HTTP status the compactor can send with this code. A caller treats
    /// any other pair as unclassified.
    #[must_use]
    pub const fn statuses(self) -> &'static [u16] {
        match self {
            Self::Disabled | Self::AlreadySelected | Self::Published => &[204],
            Self::WorkerPull => &[409],
            Self::LockContended | Self::NotVisible => &[500],
            Self::LockFailed => &[404, 409, 500],
            Self::LoadFailed | Self::PublishUnconfirmed => &[400, 404, 409, 500],
        }
    }
}

/// Attempts the reader rollout refresh and returns the reloaded projection on success.
///
/// A failed request or reload leaves the caller's original projection in use.
/// A remote compactor's answer, whatever it is, never makes the caller take the
/// compaction lock or send a compaction: only the reloaded manifest counts.
///
/// # Errors
///
/// Returns the error of a [`WorkspaceRefusal`] if the compactor or the reload
/// refuses the workspace. The caller must stop before it appends or
/// enqueues anything. For a minute, later calls return the same refusal without
/// a request, and its message says so. This is not admission: a call that overlaps the refused one skips
/// its refresh and returns `None`. A component that serves protected workspaces
/// is admitted by its compactor before each append and enqueue instead.
pub async fn refresh_lease_expiry_support(
    storage: &ScopedStorage,
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
    manifest: &OrchestrationManifest,
) -> Result<Option<(OrchestrationManifest, FoldState)>> {
    if !compactor.lease_expiry_fold_enabled()
        || manifest.uses_worker_pull()
        || manifest_supports(manifest, LEASE_EXPIRY_V1)
    {
        return Ok(None);
    }
    let target = orch_compactor_url.map(|url| {
        (
            storage.tenant_id().to_owned(),
            storage.workspace_id().to_owned(),
            url.to_owned(),
        )
    });
    if let Some(refusal) = target
        .as_ref()
        .and_then(|target| remembered_refusal(target, Instant::now()))
    {
        return Err(refusal);
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let previous = NEXT_REFRESH.load(AtomicOrdering::Relaxed);
    if now < previous
        || NEXT_REFRESH
            .compare_exchange(
                previous,
                now.saturating_add(60),
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            )
            .is_err()
    {
        return Ok(None);
    }

    let mut answer = None;
    let refreshed = async {
        // A remote controller must not take a fence an older compactor cannot publish.
        if let Some(url) = orch_compactor_url {
            answer = Some(refresh_remote_lease_expiry(url).await?);
        } else {
            publish_lease_expiry_marker(storage, compactor)
                .await
                .map_err(|(_, error)| error)?;
        }
        compactor.load_state().await
    }
    .await;
    let error = match &refreshed {
        Ok((manifest, _)) if manifest_supports(manifest, LEASE_EXPIRY_V1) => {
            return refreshed.map(Some);
        }
        Err(error) if error.workspace_refusal().is_some() => {
            if let Some((target, refusal)) = target.zip(error.workspace_refusal()) {
                remember_refusal(target, Instant::now(), (refusal, error.to_string()));
            }
            // The refusal is for this target. Another one may ask at once.
            NEXT_REFRESH.store(0, AtomicOrdering::Relaxed);
            tracing::warn!(%error, "lease expiry refresh refused; stopping this pass");
            metrics::counter!(crate::metrics::names::LEASE_EXPIRY_REFRESH_FAILED_TOTAL)
                .increment(1);
            return refreshed.map(Some);
        }
        Ok(_) => {
            let missing = "refreshed manifest does not advertise lease_expiry.v1";
            answer.map_or_else(
                || missing.to_owned(),
                |answer| format!("{missing}; the compactor answered {answer}"),
            )
        }
        Err(error) => error.to_string(),
    };
    tracing::warn!(%error, "lease expiry refresh failed; continuing with legacy semantics");
    metrics::counter!(crate::metrics::names::LEASE_EXPIRY_REFRESH_FAILED_TOTAL).increment(1);
    Ok(refreshed.ok())
}

/// Publishes the shared fold-capability barrier for `capabilities` before the
/// caller writes work that depends on them (ADR-046, "Fold capability barrier").
///
/// Holds the compaction lock and runs a capability-only fenced compaction:
/// with `compactor` in process, or through the remote compactor at
/// `orch_compactor_url`, whose request carries `required_fold_capabilities`.
/// Compactors released before the barrier reject that request, so a workspace
/// they compact keeps the legacy semantics.
///
/// # Errors
///
/// Returns an error if the lock, the compaction or its visibility fails. The
/// caller then keeps the legacy fold semantics.
pub async fn establish_fold_capability_barrier(
    storage: &ScopedStorage,
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
    capabilities: &BTreeSet<String>,
) -> Result<()> {
    let lock_path = orchestration_compaction_lock_path();
    let guard = orchestration_compaction_lock(storage)
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await?;
    let fence = guard.fencing_token().sequence();
    let result = async {
        let mut required = Box::pin(compactor.admit_effects())
            .await?
            .required_capabilities();
        required.extend(capabilities.iter().cloned());
        let visible = if let Some(url) = orch_compactor_url {
            compact_orchestration_events_fenced_requiring(
                url,
                Vec::new(),
                fence,
                lock_path,
                None,
                &required,
            )
            .await?
            .visibility_status
                == arco_core::VisibilityStatus::Visible
        } else {
            compactor
                .require_fold_capabilities_fenced(&required, fence, lock_path)
                .await?
                .visibility_status
                == CompactionVisibility::Visible
        };
        if visible {
            Ok(())
        } else {
            Err(crate::error::Error::dispatch(
                "fold-capability barrier did not become visible",
            ))
        }
    }
    .await;
    if let Err(error) = guard.release_unappended().await {
        tracing::warn!(%error, "failed to release compaction lock after the fold-capability barrier");
    }
    result
}

/// Publishes the lease expiry marker with the configured compactor under a fence.
///
/// Callers check that the feature is enabled and the workspace uses push compaction.
/// This does not check whether an earlier acquisition of the lock left an append
/// unpublished, and its publication hides such a gap.
///
/// # Errors
///
/// Returns the step that failed, with its error, if the refresh cannot be made visible.
pub async fn publish_lease_expiry_marker(
    storage: &ScopedStorage,
    compactor: &MicroCompactor,
) -> std::result::Result<(), (LeaseExpiryRefresh, crate::error::Error)> {
    let lock_path = orchestration_compaction_lock_path();
    let guard = orchestration_compaction_lock(storage)
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await
        .map_err(|error| {
            let code = if matches!(error, arco_core::Error::LockContended { .. }) {
                LeaseExpiryRefresh::LockContended
            } else {
                LeaseExpiryRefresh::LockFailed
            };
            (code, crate::error::Error::from(error))
        })?;
    let result = async {
        let admission = Box::pin(compactor.admit_effects()).await?;
        compactor
            .compact_events_fenced_requiring(
                vec![],
                &admission.required_capabilities(),
                guard.fencing_token().sequence(),
                lock_path,
            )
            .await
    }
    .await;
    if let Err(error) = guard.release_unappended().await {
        let cause = crate::error::Error::from(error).log_safe_cause();
        tracing::warn!(
            cause,
            "failed to release compaction lock after feature refresh"
        );
    }
    let published = result.map_err(|error| (LeaseExpiryRefresh::PublishUnconfirmed, error))?;
    if published.visibility_status != CompactionVisibility::Visible {
        return Err((
            LeaseExpiryRefresh::NotVisible,
            crate::error::Error::dispatch("feature refresh did not become visible"),
        ));
    }
    Ok(())
}

/// Publishes an empty compaction under a held acquisition of the orchestration
/// compaction lock.
///
/// The publication replaces the manifest pointer, so an earlier holder whose
/// lease ended can no longer publish: its pointer write matches a version that
/// is gone, and its fencing token is stale when it tries again. A caller can
/// then read state and act on it for as long as it holds the lock.
///
/// Returns whether the compaction reported that it published a manifest at exactly this
/// fence. Only the lock record's evidence uses that. A compactor that does not report it
/// gives `false`.
///
/// # Errors
///
/// Returns an error if the workspace is refused, if the fencing token is stale, or
/// if the compaction fails or does not become visible.
pub async fn fence_earlier_publishers(
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
    fencing_token: u64,
) -> Result<bool> {
    let response = admit_workspace(compactor)
        .await?
        .compact_fenced(
            orch_compactor_url,
            Vec::new(),
            &BTreeSet::new(),
            fencing_token,
            None,
        )
        .await?;
    if response.visibility_status == arco_core::VisibilityStatus::Visible {
        Ok(response.published)
    } else {
        Err(crate::error::Error::dispatch(
            "orchestration fence did not become visible",
        ))
    }
}

/// A workspace that its component may change while it holds the compaction lock.
///
/// It is for callers that take and release the lock themselves. They append and
/// compact through it, so neither can go to another workspace than the admitted
/// one, and every compaction request names what the workspace requires.
#[must_use]
pub struct AdmittedWorkspace<'a> {
    compactor: &'a MicroCompactor,
    admission: Admission,
}

/// Admits the workspace of `compactor`. Call it under the compaction lock, and
/// again under each new acquisition.
///
/// A component that serves ordinary workspaces reads nothing here.
///
/// # Errors
///
/// In protected mode, returns the error of a [`WorkspaceRefusal`] if the workspace
/// is not protected or is damaged. The caller must then append nothing.
pub async fn admit_workspace(compactor: &MicroCompactor) -> Result<AdmittedWorkspace<'_>> {
    let admission = Box::pin(compactor.admit_effects()).await?;
    Ok(AdmittedWorkspace {
        compactor,
        admission,
    })
}

impl AdmittedWorkspace<'_> {
    /// Appends a batch to the ledger.
    ///
    /// # Errors
    ///
    /// Returns the first error encountered while writing the batch. Part of it may
    /// then be in the ledger.
    pub async fn append(&self, events: Vec<OrchestrationEvent>) -> Result<()> {
        self.admission.append(events).await
    }

    /// Compacts appended events under the caller's fencing token, in process or
    /// with the remote compactor at `orch_compactor_url`. Without events it still
    /// publishes the token.
    ///
    /// The request names `capabilities` and what the workspace requires. The
    /// caller checks whether the result is visible.
    ///
    /// # Errors
    ///
    /// Returns an error if the token is stale, a capability is not supported, or
    /// the compaction fails.
    pub async fn compact_fenced(
        &self,
        orch_compactor_url: Option<&str>,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        fencing_token: u64,
        request_id: Option<&str>,
    ) -> Result<OrchestrationCompactionResponse> {
        let mut required = self.admission.required_capabilities();
        required.extend(capabilities.iter().cloned());
        let lock_path = orchestration_compaction_lock_path();
        if let Some(url) = orch_compactor_url {
            return publish_fenced_compaction(
                url,
                &event_paths,
                fencing_token,
                lock_path,
                request_id,
                &required,
            )
            .await;
        }
        let result = self
            .compactor
            .compact_events_fenced_requiring(event_paths, &required, fencing_token, lock_path)
            .await?;
        Ok(OrchestrationCompactionResponse {
            events_processed: result.events_processed,
            delta_id: result.delta_id,
            manifest_id: result.manifest_id,
            manifest_revision: result.manifest_revision,
            pointer_version: result.pointer_version,
            visibility_status: result.visibility_status.into(),
            repair_pending: result.repair_pending,
            published: result.published,
        })
    }
}

/// Appends orchestration events and triggers compaction (when configured).
///
/// In production, flow services should always compact the exact event paths they append
/// so subsequent reconciliations observe updated Parquet projections.
///
/// The append and its compaction run inside one acquisition of the
/// orchestration compaction lock, and the compaction publishes under that
/// acquisition's fencing token. [`orchestration_ledger_freshness`] depends on
/// every production append happening inside such an acquisition: an append
/// made outside one is invisible to it.
///
/// # Errors
///
/// Returns an error if appending events to the ledger fails or if remote compaction fails.
pub async fn append_events_and_compact(
    ledger: &LedgerWriter,
    orch_compactor_url: Option<&str>,
    events: Vec<OrchestrationEvent>,
) -> Result<()> {
    append_events_and_compact_from_snapshot(ledger, orch_compactor_url, events, None).await
}

/// Publishes automation decisions under the append lock. If the planning snapshot
/// has changed, recheck chunk and child-run admissions before writing the batch.
///
/// # Errors
/// Returns a retryable error if a parent stopped before admission, or if append or compaction fails.
pub async fn append_events_and_compact_from_snapshot(
    ledger: &LedgerWriter,
    orch_compactor_url: Option<&str>,
    events: Vec<OrchestrationEvent>,
    planned_from: Option<&OrchestrationManifest>,
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    append_checked_events_and_compact(ledger, orch_compactor_url, async |compactor| {
        if let Some(manifest) = planned_from {
            check_backfill_admissions(compactor, manifest, &events).await?;
        }
        Ok(events)
    })
    .await
    .map(|_| ())
}

/// Builds the in-process compactor that serves the same workspaces as `ledger`.
fn compactor_for(ledger: &LedgerWriter) -> MicroCompactor {
    MicroCompactor::new(ledger.storage()).with_workspace_mode(ledger.workspace_mode())
}

/// Admits an event batch under the same lock that fences its append and compaction.
pub(super) async fn append_checked_events_and_compact(
    ledger: &LedgerWriter,
    orch_compactor_url: Option<&str>,
    admit: impl AsyncFnOnce(&MicroCompactor) -> Result<Vec<OrchestrationEvent>>,
) -> Result<usize> {
    let guard = orchestration_compaction_lock(&ledger.storage())
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await?;
    let compactor = compactor_for(ledger);
    let events = match admit(&compactor).await {
        Ok(events) => events,
        Err(error) => {
            if let Err(release_error) = guard.release_unappended().await {
                tracing::warn!(%release_error, "failed to release compaction lock after backfill admission check failed");
            }
            return Err(error);
        }
    };
    let count = events.len();
    append_with_guard(&compactor, orch_compactor_url, events, guard).await?;
    Ok(count)
}

/// Publishes proposals only if no acquisition followed the projection used to plan them.
/// Returns false on contention, leaving the winning writer's epoch intact.
///
/// # Errors
/// Returns storage or compaction failures.
pub async fn append_events_at_epoch(
    ledger: &LedgerWriter,
    orch_compactor_url: Option<&str>,
    events: Vec<OrchestrationEvent>,
    epoch: u64,
) -> Result<bool> {
    let Some(guard) = orchestration_compaction_lock(&ledger.storage())
        .try_acquire_after(DEFAULT_LOCK_TTL, epoch)
        .await?
    else {
        return Ok(false);
    };
    let compactor = compactor_for(ledger);
    append_with_guard(&compactor, orch_compactor_url, events, guard).await?;
    Ok(true)
}

/// Loads a coherent backfill planning cut and repairs a released acquisition
/// which did not publish by fencing an empty compaction under a fresh lease.
///
/// The repair is intentionally limited to running backfills and the one
/// witness state that proves an acquisition advanced past this manifest's
/// epoch. Worker-pull, held, missing, reset and persisted-only states remain
/// fail-closed because an empty push compaction cannot safely settle them.
///
/// # Errors
///
/// Returns storage, compaction, or remote-compactor errors.
pub async fn load_backfill_cut(
    ledger: &LedgerWriter,
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
) -> Result<(OrchestrationManifest, FoldState, LedgerFreshness)> {
    let (manifest, state, freshness, repaired) =
        load_repaired_cut(ledger, compactor, orch_compactor_url, |state| {
            state.backfills.values().any(|backfill| {
                backfill.state == crate::orchestration::events::BackfillState::Running
            })
        })
        .await?;
    if repaired {
        metrics::counter!(crate::metrics::names::BACKFILL_CAS_TOTAL, "outcome" => "stale_repaired")
            .increment(1);
    }
    Ok((manifest, state, freshness))
}

/// The repair behind [`load_backfill_cut`], for any work that `needs_cut`.
/// Also returns whether it closed an epoch.
///
/// It closes the open append epoch without folding what that epoch appended:
/// the caller cannot list the ledger to find it. No push writer reports success
/// before its batch is visible, but it may still be waiting, may have crashed,
/// or may retry the same paths later. Like any other publish here, this makes
/// later sweeps read the workspace as current, so a legacy lease expiry can beat
/// a completion in the lost batch. The sweeper's `needs_cut` rules that out;
/// backfill planning accepts it. The repair evaluates `needs_cut` again under
/// the lock, see [`publish_unless_hiding`].
pub(super) async fn load_repaired_cut(
    ledger: &LedgerWriter,
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
    needs_cut: impl Fn(&FoldState) -> bool + Send + Sync,
) -> Result<(OrchestrationManifest, FoldState, LedgerFreshness, bool)> {
    let storage = ledger.storage();
    let (mut manifest, mut state) = compactor.load_state_for_legacy_effects().await?;
    let mut witness = ledger_freshness_witness(&storage, &manifest).await;
    if !repairable_unpublished_cut(&manifest, &state, &witness, &needs_cut) {
        return Ok((manifest, state, freshness_from_witness(witness), false));
    }
    let observed_epoch = manifest.epoch;

    // Another writer may have closed the epoch after the first witness. Reload
    // before taking the bucket-wide lease so a repair does not add needless churn.
    (manifest, state) = compactor.load_state_for_legacy_effects().await?;
    witness = ledger_freshness_witness(&storage, &manifest).await;
    if manifest.epoch != observed_epoch
        || !repairable_unpublished_cut(&manifest, &state, &witness, &needs_cut)
    {
        return Ok((manifest, state, freshness_from_witness(witness), false));
    }

    let published = publish_unless_hiding(
        compactor,
        orch_compactor_url,
        Vec::new(),
        Vec::new(),
        needs_cut,
    )
    .await?;
    (manifest, state) = compactor.load_state_for_legacy_effects().await?;
    witness = ledger_freshness_witness(&storage, &manifest).await;
    let repaired = published && witness.is_ok();
    Ok((manifest, state, freshness_from_witness(witness), repaired))
}

/// Publishes `guarded`, or an empty compaction, unless that would hide an
/// unpublished append that `may_hide` does not allow. Returns whether it was
/// admitted.
///
/// `repairs` are published whether or not `guarded` is admitted, ahead of it in
/// the same batch, and can hide an unpublished append like any other ordinary
/// publish. This check protects `guarded` only. Dropping them with it would be
/// worse: the ledger is stale by then, and once it also lags, no later sweep
/// plans them again until something else publishes. They cannot vouch for
/// `guarded` either. A repair that another writer already recorded may publish
/// nothing, and then `guarded` alone would close the epoch.
///
/// If the check itself fails, nothing is appended or published. That includes a
/// workspace that moved to a claimed pointer or to worker pull while this waited
/// for the lock: compaction would refuse it, but only after the append.
///
/// A check made before taking the lock proves nothing about what is published
/// under it: another writer can publish and then lose an append in between. So
/// this decides on the manifest it reads under the lock. That excludes every
/// writer whose lease is still valid. It does not exclude an unclaimed publisher
/// that paused after its last lock check and outlived its lease: that one can
/// still win the pointer write if the pointer has not changed. The same is true
/// of every unclaimed publish.
///
/// - The fence follows a published, nonzero epoch directly. Every earlier
///   acquisition has published, so there is no unpublished epoch to hide.
/// - Otherwise an earlier acquisition did not publish here, or no fenced publish
///   has happened yet (epoch 0), and `may_hide` decides on the state this
///   publish would build on.
///
/// Declining with no `repairs` releases the lock without publishing. That
/// happens only when an epoch is already open or no fenced publish has happened,
/// so it never makes a current workspace stale.
pub(super) async fn publish_unless_hiding(
    compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
    repairs: Vec<OrchestrationEvent>,
    guarded: Vec<OrchestrationEvent>,
    may_hide: impl Fn(&FoldState) -> bool + Send + Sync,
) -> Result<bool> {
    let guard = orchestration_compaction_lock(compactor.scoped_storage())
        .acquire(DEFAULT_LOCK_TTL, 10)
        .await?;
    let fence = guard.fencing_token().sequence();
    let admitted: Result<bool> = async {
        let manifest = compactor.load_current_manifest_for_legacy_effects().await?;
        if manifest.uses_worker_pull() {
            return Err(crate::error::Error::configuration(
                "use the worker-pull host for this workspace",
            ));
        }
        let watermarks = &manifest.watermarks;
        if manifest.epoch != 0
            && manifest.epoch.checked_add(1) == Some(fence)
            && watermarks.last_committed_event_id == watermarks.last_visible_event_id
        {
            return Ok(true);
        }
        Ok(may_hide(
            &compactor.load_manifest_projection(&manifest).await?,
        ))
    }
    .await;
    let mut events = repairs;
    if matches!(admitted, Ok(true)) {
        events.extend(guarded);
    }
    if admitted.is_err() || (matches!(admitted, Ok(false)) && events.is_empty()) {
        if let Err(error) = guard.release_unappended().await {
            tracing::warn!(%error, "failed to release compaction lock after declining to publish");
        }
    } else {
        append_with_guard(compactor, orch_compactor_url, events, guard).await?;
    }
    admitted
}

fn repairable_unpublished_cut(
    manifest: &OrchestrationManifest,
    state: &FoldState,
    witness: &std::result::Result<(), WitnessGap>,
    needs_cut: impl Fn(&FoldState) -> bool,
) -> bool {
    !manifest.uses_worker_pull()
        && matches!(witness, Err(WitnessGap::UnpublishedAcquisition { .. }))
        && needs_cut(state)
}

/// Appends and compacts one batch under `guard`.
///
/// The workspace is the one of `local_compactor`. There is no second writer that
/// could point to another one.
///
/// Every append of this module passes here. In protected mode the workspace is
/// admitted first, and a refusal appends nothing. An ordinary component appends
/// without reading the pointer, as it always did.
async fn append_with_guard(
    local_compactor: &MicroCompactor,
    orch_compactor_url: Option<&str>,
    events: Vec<OrchestrationEvent>,
    guard: arco_core::lock::LockGuard<dyn StorageBackend>,
) -> Result<()> {
    let admission = match Box::pin(local_compactor.admit_effects()).await {
        Ok(admission) => admission,
        Err(error) => {
            if let Err(release_error) = guard.release_unappended().await {
                tracing::warn!(%release_error, "failed to release compaction lock after a refused admission");
            }
            return Err(error);
        }
    };
    let event_paths: Vec<String> = events.iter().map(LedgerWriter::event_path).collect();
    let protection = admission.required_capabilities();
    let mut required_fold_capabilities = fold_capabilities::required_by(&events);
    required_fold_capabilities.extend(protection.iter().cloned());
    let lock_path = orchestration_compaction_lock_path();
    let result: Result<bool> = async {
        admission.append(events).await?;
        if let Some(url) = orch_compactor_url {
            let response = publish_fenced_compaction(
                url,
                &event_paths,
                guard.fencing_token().sequence(),
                lock_path,
                None,
                &required_fold_capabilities,
            )
            .await?;
            if response.visibility_status != arco_core::VisibilityStatus::Visible {
                return Err(crate::error::Error::dispatch(format!(
                    "orchestration compaction did not become visible: {}",
                    response.visibility_status.as_str()
                )));
            }
            Ok(response.published)
        } else {
            let result = Box::pin(local_compactor.compact_events_fenced_requiring(
                event_paths,
                &protection,
                guard.fencing_token().sequence(),
                lock_path,
            ))
            .await?;
            if result.visibility_status.as_str() != arco_core::VisibilityStatus::Visible.as_str() {
                return Err(crate::error::Error::dispatch(format!(
                    "orchestration compaction did not become visible: {}",
                    result.visibility_status.as_str()
                )));
            }
            Ok(result.published)
        }
    }
    .await;

    let released = if matches!(result, Ok(true)) {
        guard.release_published().await
    } else {
        guard.release().await
    };
    if let Err(error) = released {
        tracing::warn!(
            error = %error,
            "failed to release orchestration compaction lock; relying on TTL cleanup"
        );
    }
    result.map(|_| ())
}

async fn check_backfill_admissions(
    compactor: &MicroCompactor,
    planned_from: &OrchestrationManifest,
    events: &[OrchestrationEvent],
) -> Result<()> {
    use crate::orchestration::events::{OrchestrationEventData, SourceRef};
    fn admission(event: &OrchestrationEvent) -> Option<(&str, Option<&str>)> {
        match &event.data {
            OrchestrationEventData::BackfillChunkPlanned { backfill_id, .. }
            | OrchestrationEventData::RunRequested {
                trigger_source_ref: SourceRef::Backfill { backfill_id, .. },
                ..
            } => Some((backfill_id, None)),
            OrchestrationEventData::RunTriggered { labels, run_id, .. } => {
                Some((labels.get("arco.backfill_id")?, Some(run_id)))
            }
            _ => None,
        }
    }
    if !events.iter().any(|event| admission(event).is_some()) {
        return Ok(());
    }
    let current = compactor.load_current_manifest_only().await?;
    if current.revision_ulid == planned_from.revision_ulid {
        return Ok(());
    }
    let state = compactor.load_manifest_projection(&current).await?;
    for (id, run_id) in events.iter().filter_map(admission) {
        let run_exists = run_id.is_some_and(|id| state.runs.contains_key(id));
        let allowed = state
            .backfills
            .get(id)
            .map_or(run_exists, |row| row.state.admits_child(run_exists));
        if !allowed {
            return Err(crate::error::Error::dispatch(format!(
                "backfill {id} stopped before admission; retry reconciliation"
            )));
        }
    }
    Ok(())
}

/// Reports whether an append epoch is open for a loaded orchestration
/// projection, from one exact-key read of the orchestration compaction lock.
///
/// It compares the lock's fencing sequence with the epoch of the last visible
/// publish. That is an epoch comparison, not proof that the projection holds
/// every durable event: see "This is not a contiguous-frontier proof" below.
///
/// # The witness
///
/// Every production append runs inside one acquisition of the orchestration
/// compaction lock (see [`append_events_and_compact`]). Each acquisition takes
/// the next fencing sequence, the compactor publishes only under the lock's
/// current sequence and stamps it into the manifest `epoch`, and releasing the
/// lock leaves an expired record that keeps its sequence. So when the lock is
/// free and its sequence equals the epoch of the visible manifest, no
/// acquisition has started since the last publish and no append epoch is
/// open: the function reports [`LedgerFreshness::Current`].
///
/// Pass the manifest returned by the same
/// [`MicroCompactor::load_state`] call that produced the projection being
/// judged. The lock is read after it: an acquisition that starts between the
/// two reads shows as a newer sequence and gives Stale, never a false
/// Current. Reading the lock first would let such an acquisition hide.
///
/// The read is a single get of the lock record. The function never lists,
/// writes, acquires or breaks the lock, so it needs read access to that one
/// object and no list permission, and it cannot wait on a lock holder.
///
/// # When it reports Stale
///
/// Every other case reports [`LedgerFreshness::Stale`]. Backfill planning waits
/// for a current cut, and the sweeper applies its freshness rules:
///
/// - the manifest's committed and visible watermarks differ (a persisted-only
///   publish);
/// - the manifest epoch is zero (no fenced publish yet);
/// - the lock record is missing, cannot be read (a denied read, a transport
///   error) or cannot be parsed;
/// - the lock is held;
/// - the lock sequence is ahead of the epoch: an acquisition after the last
///   publish never published, because its writer crashed, its compaction
///   failed or published nothing, or it appended nothing (a cancel that finds
///   the run missing, terminal or already cancelled);
/// - the lock sequence is behind the epoch: the record was reset.
///
/// Missing, unreadable and regressed records are logged at warn level, the
/// transient states at debug level, with the reason, the lock sequence and the
/// published epoch as fields.
///
/// # This is not a contiguous-frontier proof
///
/// The witness counts acquisitions against publishes; it does not look at
/// event ids. It cannot see:
///
/// - an append made outside the lock protocol;
/// - an earlier acquisition's unpublished batch once a later acquisition has
///   published, whatever the event-id order. The ledger listing this witness
///   replaced caught such a batch when its ids sorted above the fold
///   watermark, which happens with producer clock skew or when a holder mints
///   its event after acquiring the lock:
///   [`OrchestrationStateService::cancel_run`](crate::orchestration::state::OrchestrationStateService::cancel_run)
///   reloads state under the lock and only then mints its cancel event, so a
///   cancel that stalls past the lock lease can append above the watermark of
///   the next holder's publish. The witness reports Current there.
///
/// [`LedgerFreshness::Current`] therefore means "no append epoch is open",
/// not "every durable event is included". Callers must not treat it as
/// authorisation to destroy evidence; the anti-entropy sweeper accepts it
/// only for non-destructive repairs and still applies the wall-clock guard
/// before force-failing a RUNNING task (see
/// [`crate::orchestration::controllers::AntiEntropySweeper::scan_with_ledger_freshness`]).
///
/// # Shared lock and record resets
///
/// The lock record sits at the bucket root and is shared by every tenant and
/// workspace in the bucket. An acquisition for another workspace, a cancel
/// that appends nothing, and an append whose compaction fails all leave this
/// workspace Stale until its own next publish. That fails closed. Where the
/// ledger listing that this witness replaced was denied, the listing always
/// reported Stale, so this costs nothing there. Where that listing worked, it
/// proved an idle workspace current from the workspace's own events, so a
/// bucket with more than one orchestration workspace loses idle-workspace
/// retry bootstrap and re-drive whenever another workspace took the lock after
/// this workspace's last publish. That lasts until the lock is scoped to each
/// workspace.
///
/// A deleted record restarts at sequence 1 while published epochs keep their
/// value, so the witness reports Stale until the shared sequence climbs back
/// to this workspace's own epoch. At exactly that sequence it can report
/// Current for an acquisition that never published, because an epoch that is
/// not raised cannot tell the two apart. Once the sequence has passed this
/// workspace's epoch, its next publish brings the two back in step. The
/// record must never be deleted: release and
/// [`DistributedLock::force_break`](arco_core::lock::DistributedLock::force_break)
/// expire it in place and keep the sequence.
pub async fn orchestration_ledger_freshness(
    storage: &ScopedStorage,
    manifest: &OrchestrationManifest,
) -> LedgerFreshness {
    freshness_from_witness(ledger_freshness_witness(storage, manifest).await)
}

fn freshness_from_witness(witness: std::result::Result<(), WitnessGap>) -> LedgerFreshness {
    match witness {
        Ok(()) => LedgerFreshness::Current,
        Err(gap) => {
            if gap.is_anomalous() {
                tracing::warn!(
                    reason = gap.reason(),
                    lock_sequence = gap.lock_sequence(),
                    published_epoch = gap.published_epoch(),
                    error = gap.error(),
                    "orchestration ledger freshness witness is unavailable"
                );
            } else {
                tracing::debug!(
                    reason = gap.reason(),
                    lock_sequence = gap.lock_sequence(),
                    published_epoch = gap.published_epoch(),
                    "orchestration ledger freshness is stale"
                );
            }
            LedgerFreshness::Stale
        }
    }
}

/// Why the freshness witness could not show that every append epoch was
/// published.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WitnessGap {
    /// The committed and visible watermarks differ: the last publish was
    /// persisted without becoming visible.
    PersistedOnlyPublish,
    /// No fenced publish has stamped the manifest epoch yet.
    NoFencedPublish,
    /// The lock record does not exist although a fenced publish happened.
    LockRecordMissing { published_epoch: u64 },
    /// The lock record could not be read or parsed.
    LockRecordUnreadable { published_epoch: u64, error: String },
    /// A holder has the lock, so an append epoch may be open.
    LockHeld {
        lock_sequence: u64,
        published_epoch: u64,
    },
    /// An acquisition after the last publish never published.
    UnpublishedAcquisition {
        lock_sequence: u64,
        published_epoch: u64,
    },
    /// The lock sequence is behind the published epoch: the record was reset.
    LockSequenceRegressed {
        lock_sequence: u64,
        published_epoch: u64,
    },
}

impl WitnessGap {
    /// Stable reason label for logs.
    const fn reason(&self) -> &'static str {
        match self {
            Self::PersistedOnlyPublish => "persisted_only_publish",
            Self::NoFencedPublish => "no_fenced_publish",
            Self::LockRecordMissing { .. } => "lock_record_missing",
            Self::LockRecordUnreadable { .. } => "lock_record_unreadable",
            Self::LockHeld { .. } => "lock_held",
            Self::UnpublishedAcquisition { .. } => "unpublished_acquisition",
            Self::LockSequenceRegressed { .. } => "lock_sequence_regressed",
        }
    }

    const fn lock_sequence(&self) -> Option<u64> {
        match self {
            Self::LockHeld { lock_sequence, .. }
            | Self::UnpublishedAcquisition { lock_sequence, .. }
            | Self::LockSequenceRegressed { lock_sequence, .. } => Some(*lock_sequence),
            Self::PersistedOnlyPublish
            | Self::NoFencedPublish
            | Self::LockRecordMissing { .. }
            | Self::LockRecordUnreadable { .. } => None,
        }
    }

    const fn published_epoch(&self) -> Option<u64> {
        match self {
            Self::LockRecordMissing { published_epoch }
            | Self::LockRecordUnreadable {
                published_epoch, ..
            }
            | Self::LockHeld {
                published_epoch, ..
            }
            | Self::UnpublishedAcquisition {
                published_epoch, ..
            }
            | Self::LockSequenceRegressed {
                published_epoch, ..
            } => Some(*published_epoch),
            Self::PersistedOnlyPublish | Self::NoFencedPublish => None,
        }
    }

    fn error(&self) -> Option<&str> {
        match self {
            Self::LockRecordUnreadable { error, .. } => Some(error.as_str()),
            Self::PersistedOnlyPublish
            | Self::NoFencedPublish
            | Self::LockRecordMissing { .. }
            | Self::LockHeld { .. }
            | Self::UnpublishedAcquisition { .. }
            | Self::LockSequenceRegressed { .. } => None,
        }
    }

    /// Whether the gap points at a broken witness rather than at ordinary
    /// traffic: these need an operator, the others clear on the next publish.
    const fn is_anomalous(&self) -> bool {
        matches!(
            self,
            Self::LockRecordMissing { .. }
                | Self::LockRecordUnreadable { .. }
                | Self::LockSequenceRegressed { .. }
        )
    }
}

/// The checks behind [`orchestration_ledger_freshness`], in order.
async fn ledger_freshness_witness(
    storage: &ScopedStorage,
    manifest: &OrchestrationManifest,
) -> std::result::Result<(), WitnessGap> {
    let watermarks = &manifest.watermarks;
    if watermarks.last_committed_event_id != watermarks.last_visible_event_id {
        return Err(WitnessGap::PersistedOnlyPublish);
    }
    let published_epoch = manifest.epoch;
    if published_epoch == 0 {
        return Err(WitnessGap::NoFencedPublish);
    }

    let lock = orchestration_compaction_lock(storage);
    let record = match lock.read_lock_info().await {
        Ok(Some(record)) => record,
        Ok(None) => return Err(WitnessGap::LockRecordMissing { published_epoch }),
        Err(error) => {
            return Err(WitnessGap::LockRecordUnreadable {
                published_epoch,
                error: error.to_string(),
            });
        }
    };
    let lock_sequence = record.sequence_number;
    if !record.is_expired() {
        return Err(WitnessGap::LockHeld {
            lock_sequence,
            published_epoch,
        });
    }
    match lock_sequence.cmp(&published_epoch) {
        Ordering::Equal => Ok(()),
        Ordering::Greater => Err(WitnessGap::UnpublishedAcquisition {
            lock_sequence,
            published_epoch,
        }),
        Ordering::Less => Err(WitnessGap::LockSequenceRegressed {
            lock_sequence,
            published_epoch,
        }),
    }
}

/// Storage doubles shared by the flow service and sweeper tests.
#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::BTreeSet;
    use std::ops::Range;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;

    use arco_core::MemoryBackend;
    use arco_core::storage::{
        ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
    };

    /// A backend that refuses every listing, the way a flow controller
    /// identity granted object reads and creates but no list permission is
    /// refused.
    ///
    /// It can also refuse reads of chosen keys, and it records each operation
    /// it receives. [`Self::full_access`] reaches the same objects without
    /// either restriction, for seeding and inspection.
    #[derive(Debug, Default)]
    pub struct ListDeniedBackend {
        inner: Arc<MemoryBackend>,
        denied_reads: Mutex<BTreeSet<String>>,
        failing_reads: Mutex<BTreeSet<String>>,
        operations: Mutex<Vec<String>>,
        paused_lock_read: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    }

    impl ListDeniedBackend {
        /// Pauses the next lock read until the returned release signal is sent.
        pub fn pause_next_lock_read(&self) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
            let reached = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            *self.paused_lock_read.lock().expect("lock read hook") =
                Some((reached.clone(), release.clone()));
            (reached, release)
        }
        /// The same objects, with listing and every read allowed.
        pub fn full_access(&self) -> Arc<MemoryBackend> {
            Arc::clone(&self.inner)
        }

        /// Refuses reads (get, ranged get and head) of `path` from now on.
        pub fn deny_reads_of(&self, path: &str) {
            self.denied_reads
                .lock()
                .expect("denied reads")
                .insert(path.to_string());
        }

        /// Fails only the next read of `path`.
        pub fn fail_next_read_of(&self, path: &str) {
            self.failing_reads
                .lock()
                .expect("failing reads")
                .insert(path.to_string());
        }

        /// Returns the operations received so far, as `"{operation} {path}"`,
        /// and forgets them.
        pub fn take_operations(&self) -> Vec<String> {
            std::mem::take(&mut *self.operations.lock().expect("operations"))
        }

        fn record(&self, operation: &str, path: &str) {
            self.operations
                .lock()
                .expect("operations")
                .push(format!("{operation} {path}"));
        }

        fn check_read(&self, path: &str) -> arco_core::Result<()> {
            if self
                .denied_reads
                .lock()
                .expect("denied reads")
                .contains(path)
            {
                return Err(arco_core::Error::storage(format!(
                    "injected: read of {path} denied"
                )));
            }
            if self
                .failing_reads
                .lock()
                .expect("failing reads")
                .remove(path)
            {
                return Err(arco_core::Error::storage(format!(
                    "injected: read of {path} failed once"
                )));
            }
            Ok(())
        }
    }

    fn listing_denied(prefix: &str) -> arco_core::Error {
        arco_core::Error::storage(format!("injected: listing {prefix} denied"))
    }

    #[async_trait]
    impl StorageBackend for ListDeniedBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.record("get", path);
            self.check_read(path)?;
            if path == crate::orchestration_compaction_lock_path() {
                let pause = self.paused_lock_read.lock().expect("lock read hook").take();
                if let Some((reached, release)) = pause {
                    reached.notify_one();
                    release.notified().await;
                }
            }
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.record("get_range", path);
            self.check_read(path)?;
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            self.record("put", path);
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.record("delete", path);
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.record("list", prefix);
            Err(listing_denied(prefix))
        }

        async fn list_page(
            &self,
            prefix: &str,
            _start_after: Option<&str>,
            _limit: usize,
        ) -> arco_core::Result<ListPage> {
            self.record("list", prefix);
            Err(listing_denied(prefix))
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.record("head", path);
            self.check_read(path)?;
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;

    use arco_core::lock::{LockGuard, LockInfo};
    use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
    use arco_core::{FlowPaths, MemoryBackend, ScopedStorage};
    use chrono::Utc;
    use ulid::Ulid;

    use super::test_support::ListDeniedBackend;
    use super::*;
    use crate::orchestration::compactor::MicroCompactor;
    use crate::orchestration::events::{OrchestrationEventData, PartitionSelector, TriggerInfo};

    mod workspace_evidence;

    #[derive(Debug)]
    struct LockReleaseFailureBackend {
        inner: MemoryBackend,
    }

    impl LockReleaseFailureBackend {
        fn new() -> Self {
            Self {
                inner: MemoryBackend::new(),
            }
        }
    }

    #[async_trait]
    impl StorageBackend for LockReleaseFailureBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            self.inner.get(path).await
        }

        async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            if path == orchestration_compaction_lock_path()
                && matches!(precondition, WritePrecondition::MatchesVersion(_))
            {
                return Err(arco_core::Error::storage(
                    "injected lock release failure for test",
                ));
            }
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            self.inner.delete(path).await
        }

        async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
            self.inner.head(path).await
        }

        async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    #[tokio::test]
    async fn remotely_compacts_the_fence_when_admission_discards_all_verdicts() {
        use arco_core::{
            OrchestrationCompactRequest, OrchestrationCompactionResponse, VisibilityStatus,
        };
        use axum::{Json, Router, routing::post};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let storage = memory_storage();
        let compactor = MicroCompactor::new(storage.clone());
        let route = post(move |Json(request): Json<OrchestrationCompactRequest>| {
            let compactor = compactor.clone();
            async move {
                assert!(request.event_paths.is_empty());
                let result = compactor
                    .compact_events_fenced(
                        request.event_paths,
                        request.fencing_token,
                        &request.lock_path,
                    )
                    .await
                    .unwrap();
                assert_eq!(result.visibility_status, CompactionVisibility::Visible);
                Json(OrchestrationCompactionResponse {
                    events_processed: result.events_processed,
                    delta_id: result.delta_id,
                    manifest_id: result.manifest_id,
                    manifest_revision: result.manifest_revision,
                    pointer_version: result.pointer_version,
                    visibility_status: VisibilityStatus::Visible,
                    repair_pending: result.repair_pending,
                    published: true,
                })
            }
        });
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/compact", route))
                .await
                .unwrap();
        });
        let count = append_checked_events_and_compact(
            &LedgerWriter::new(storage.clone()),
            Some(&url),
            async |_| Ok(vec![]),
        )
        .await
        .unwrap();
        assert_eq!(count, 0);
        let manifest = MicroCompactor::new(storage.clone())
            .load_current_manifest_only()
            .await
            .unwrap();
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current
        );
        server.abort();
    }

    #[tokio::test]
    async fn append_events_and_compact_makes_inline_writes_visible_without_remote_compactor() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("storage");
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let ledger = LedgerWriter::new(storage.clone());
        let compactor = MicroCompactor::new(storage);

        append_events_and_compact(
            &ledger,
            None,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: "run_inline_visible".to_string(),
                    plan_id: "plan_inline_visible".to_string(),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            )],
        )
        .await
        .expect("append and compact");

        let (_manifest, state) = compactor.load_state().await.expect("load state");
        assert!(
            state.runs.contains_key("run_inline_visible"),
            "inline append+compact must leave the emitted event visible to readers"
        );
    }

    #[tokio::test]
    async fn append_events_and_compact_succeeds_when_lock_release_fails_after_visible_compaction() {
        let backend = Arc::new(LockReleaseFailureBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("storage");
        MicroCompactor::provision_workspace(&storage).await.unwrap();
        let ledger = LedgerWriter::new(storage.clone());
        let compactor = MicroCompactor::new(storage);

        let result = append_events_and_compact(
            &ledger,
            None,
            vec![OrchestrationEvent::new(
                "tenant",
                "workspace",
                OrchestrationEventData::RunTriggered {
                    run_id: "run_release_failure".to_string(),
                    plan_id: "plan_release_failure".to_string(),
                    trigger: TriggerInfo::Manual {
                        user_id: "tester".to_string(),
                    },
                    root_assets: vec![],
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            )],
        )
        .await;

        assert!(
            result.is_ok(),
            "post-commit lock release failures should not fail the caller"
        );

        let (_manifest, state) = compactor.load_state().await.expect("load state");
        assert!(state.runs.contains_key("run_release_failure"));
    }

    fn sample_event(run_id: &str) -> OrchestrationEvent {
        OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::RunTriggered {
                run_id: run_id.to_string(),
                plan_id: format!("plan_{run_id}"),
                trigger: TriggerInfo::Manual {
                    user_id: "tester".to_string(),
                },
                root_assets: vec![],
                run_key: None,
                labels: std::collections::HashMap::new(),
                code_version: None,
            },
        )
    }

    fn memory_storage() -> ScopedStorage {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace")
            .expect("storage");
        futures::executor::block_on(MicroCompactor::provision_workspace(&storage)).unwrap();
        storage
    }

    async fn load_manifest(storage: &ScopedStorage) -> OrchestrationManifest {
        MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .expect("load state")
            .0
    }

    /// Appends one event for `run_id` in the storage's own workspace through
    /// the locked, fenced path every production writer uses, and returns the
    /// manifest that publish made visible.
    async fn publish(storage: &ScopedStorage, run_id: &str) -> OrchestrationManifest {
        let mut event = sample_event(run_id);
        event.workspace_id = storage.workspace_id().to_string();
        append_events_and_compact(&LedgerWriter::new(storage.clone()), None, vec![event])
            .await
            .expect("append and compact");
        load_manifest(storage).await
    }

    /// Takes the orchestration compaction lock the way every appender does.
    async fn acquire(storage: &ScopedStorage) -> LockGuard<dyn StorageBackend> {
        orchestration_compaction_lock(storage)
            .acquire(DEFAULT_LOCK_TTL, 1)
            .await
            .expect("acquire the orchestration compaction lock")
    }

    #[tokio::test]
    async fn competing_admissions_from_one_cut_publish_only_one_batch() {
        let storage = memory_storage();
        let manifest = publish(&storage, "seed").await;
        let ledger = LedgerWriter::new(storage.clone());
        let (left, right) = tokio::join!(
            append_events_at_epoch(&ledger, None, vec![sample_event("left")], manifest.epoch),
            append_events_at_epoch(&ledger, None, vec![sample_event("right")], manifest.epoch),
        );
        assert_ne!(left.unwrap(), right.unwrap());
        let (current, state) = MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .unwrap();
        assert_eq!(current.epoch, manifest.epoch + 1);
        assert_eq!(state.runs.len(), 2);
        assert_eq!(
            orchestration_ledger_freshness(&storage, &current).await,
            LedgerFreshness::Current
        );
    }

    #[tokio::test]
    async fn load_backfill_cut_repairs_a_released_unpublished_acquisition() {
        let storage = memory_storage();
        let ledger = LedgerWriter::new(storage.clone());
        let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
        let event = OrchestrationEvent::new(
            "tenant",
            "workspace",
            OrchestrationEventData::BackfillCreated {
                backfill_id: "bf".into(),
                client_request_id: "request".into(),
                asset_selection: vec!["a.x".into()],
                code_version: None,
                partition_selector: PartitionSelector::Explicit {
                    partition_keys: vec!["region=s:YQ".into()],
                },
                total_partitions: 1,
                chunk_size: 1,
                max_concurrent_runs: 1,
                parent_backfill_id: None,
            },
        );
        let guard = acquire(&storage).await;
        ledger.append(event.clone()).await.expect("append backfill");
        compactor
            .compact_events_fenced(
                vec![LedgerWriter::event_path(&event)],
                guard.fencing_token().sequence(),
                orchestration_compaction_lock_path(),
            )
            .await
            .expect("publish configured compactor");
        guard.release().await.expect("release seed lock");
        let before = load_manifest(&storage).await;
        assert!(!manifest_supports(&before, LEASE_EXPIRY_V1));
        acquire(&storage)
            .await
            .release()
            .await
            .expect("release unpublished acquisition");

        // Use the opposite of the process default so constructing a new compactor cannot pass.
        let enable_marker = !MicroCompactor::new(storage.clone()).lease_expiry_fold_enabled();
        let compactor = compactor.with_lease_expiry_fold_support(enable_marker);
        let (repaired, state, freshness) = load_backfill_cut(&ledger, &compactor, None)
            .await
            .expect("repair cut");

        assert_eq!(freshness, LedgerFreshness::Current);
        assert_eq!(repaired.epoch, before.epoch + 2);
        assert_eq!(
            repaired.watermarks.last_visible_event_id,
            before.watermarks.last_visible_event_id
        );
        assert_eq!(
            manifest_supports(&repaired, LEASE_EXPIRY_V1),
            enable_marker,
            "repair must preserve the supplied local compactor configuration"
        );
        assert!(state.backfills.contains_key("bf"));
        assert_eq!(
            orchestration_ledger_freshness(&storage, &repaired).await,
            LedgerFreshness::Current
        );
    }

    /// Publishes a repair and a guarded event, and returns the outcome and
    /// whether either event reached the ledger.
    async fn publish_guarded(storage: &ScopedStorage, may_hide: bool) -> (Result<bool>, bool) {
        let events = [sample_event("repair"), sample_event("guarded")];
        let paths = events.each_ref().map(LedgerWriter::event_path);
        let [repair, guarded] = events;
        let outcome = publish_unless_hiding(
            &MicroCompactor::new(storage.clone()),
            None,
            vec![repair],
            vec![guarded],
            |_| may_hide,
        )
        .await;
        let mut appended = false;
        for path in paths {
            appended |= storage.head_raw(&path).await.expect("head event").is_some();
        }
        (outcome, appended)
    }

    /// The caller is told the publish failed, so nothing may have been appended
    /// or published, and the open epoch must stay open.
    #[tokio::test]
    async fn a_failed_check_under_the_lock_appends_and_publishes_nothing() {
        let backend = Arc::new(ListDeniedBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("storage");
        let seeding =
            ScopedStorage::new(backend.full_access(), "tenant", "workspace").expect("storage");
        MicroCompactor::provision_workspace(&seeding)
            .await
            .expect("provision");
        let before = publish(&storage, "seed").await;
        acquire(&storage).await.release().await.expect("open epoch");

        backend.fail_next_read_of(
            "tenant=tenant/workspace=workspace/state/orchestration/manifest.pointer.json",
        );
        let (outcome, appended) = publish_guarded(&storage, true).await;

        let error = outcome.expect_err("the check failed").to_string();
        assert!(error.contains("failed once"), "{error}");
        assert!(!appended, "a failed check left ledger events behind");
        let after = load_manifest(&storage).await;
        assert_eq!(after.revision_ulid, before.revision_ulid);
        assert_eq!(
            orchestration_ledger_freshness(&storage, &after).await,
            LedgerFreshness::Stale
        );
        acquire(&storage).await.release().await.expect("lock free");
    }

    #[tokio::test]
    async fn a_pointer_missing_under_the_lock_leaves_no_ledger_events() {
        let storage = memory_storage();
        publish(&storage, "seed").await;
        storage
            .delete(crate::paths::orchestration_manifest_pointer_path())
            .await
            .expect("lose the pointer");

        let (outcome, appended) = publish_guarded(&storage, true).await;

        assert!(
            matches!(
                outcome,
                Err(crate::error::Error::MissingManifestPointer { .. })
            ),
            "{outcome:?}"
        );
        assert!(!appended, "a failed check left ledger events behind");
        acquire(&storage).await.release().await.expect("lock free");
    }

    /// Epoch 0 records no fenced publish, so the first fence does not show that
    /// earlier appends were published.
    #[tokio::test]
    async fn the_first_fence_over_an_unfenced_manifest_still_needs_the_check() {
        let storage = memory_storage();
        let seed = sample_event("seed");
        LedgerWriter::new(storage.clone())
            .append(seed.clone())
            .await
            .expect("append");
        let compactor = MicroCompactor::new(storage.clone());
        compactor
            .compact_events(vec![LedgerWriter::event_path(&seed)])
            .await
            .expect("unfenced publish");
        assert_eq!(load_manifest(&storage).await.epoch, 0);

        let admitted = publish_unless_hiding(
            &compactor,
            None,
            Vec::new(),
            vec![sample_event("guarded")],
            |_| false,
        )
        .await
        .expect("decline");

        assert!(!admitted);
        let (after, state) = compactor.load_state().await.expect("load state");
        assert_eq!(after.epoch, 0);
        assert!(!state.runs.contains_key("guarded"));
    }

    /// The workspace can change hands while the sweeper waits for the lock.
    /// Compaction would refuse the batch, but only after it was appended.
    #[tokio::test]
    async fn a_pointer_claimed_before_the_lock_leaves_no_ledger_events() {
        use base64::Engine as _;

        let storage = memory_storage();
        publish(&storage, "seed").await;
        let path = crate::paths::orchestration_manifest_pointer_path();
        let pointer = storage.get_raw(path).await.expect("pointer");
        let claimed = serde_json::json!({
            "envelope_version": 1,
            "logical_pointer_base64": base64::engine::general_purpose::STANDARD.encode(&pointer),
            "claim": { "lease_sequence": 1, "acquisition_id": "durable-push" },
        });
        storage
            .put_raw(
                path,
                serde_json::to_vec(&claimed).expect("encode").into(),
                WritePrecondition::None,
            )
            .await
            .expect("claim the pointer");

        let (outcome, appended) = publish_guarded(&storage, true).await;

        let error = outcome.expect_err("claimed pointer").to_string();
        assert!(
            error.contains(crate::error::CLAIMED_MANIFEST_POINTER),
            "{error}"
        );
        assert!(!appended, "a refused workspace received ledger events");
    }

    #[tokio::test]
    async fn worker_pull_selected_before_the_lock_leaves_no_ledger_events() {
        use crate::orchestration::compactor::manifest::MANIFEST_SCHEMA_VERSION_WORKER_PULL;

        let storage = memory_storage();
        let mut manifest = publish(&storage, "seed").await;
        manifest.schema_version = MANIFEST_SCHEMA_VERSION_WORKER_PULL;
        manifest.fold_capabilities.clear();
        manifest.fold_capability_base_schema_version = None;
        // A delta from push mode has none of the deletions this schema needs.
        manifest.l0_deltas.clear();
        manifest.l0_count = 0;
        let path = crate::paths::orchestration_manifest_snapshot_path(&manifest.manifest_id);
        let mut selected = serde_json::to_value(&manifest).expect("encode");
        selected["worker_pull"] = serde_json::json!({
            "config_id": "test",
            "permits": [],
            "last_generation": 0,
            "accepted_runs": {},
            "receipts": {},
            "events": [],
        });
        storage
            .put_raw(
                &path,
                serde_json::to_vec(&selected).expect("encode").into(),
                WritePrecondition::None,
            )
            .await
            .expect("select worker pull");
        assert!(load_manifest(&storage).await.uses_worker_pull());

        let (outcome, appended) = publish_guarded(&storage, true).await;

        assert!(!appended, "a refused workspace received ledger events");
        let error = outcome.expect_err("worker pull").to_string();
        assert!(error.contains("worker-pull host"), "{error}");
    }

    #[tokio::test]
    async fn idle_rollout_refresh_leaves_watermark_unchanged() {
        let storage = memory_storage();
        let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
        compactor
            .compact_events(vec![])
            .await
            .expect("initial manifest");
        let before = load_manifest(&storage).await;
        assert!(!manifest_supports(&before, LEASE_EXPIRY_V1));
        let compactor = compactor.with_lease_expiry_fold_support(true);
        publish_lease_expiry_marker(&storage, &compactor)
            .await
            .unwrap();
        let after = load_manifest(&storage).await;
        assert!(manifest_supports(&after, LEASE_EXPIRY_V1));
        assert_eq!(
            before.watermarks.last_processed_at,
            after.watermarks.last_processed_at
        );
        acquire(&storage)
            .await
            .release()
            .await
            .expect("refresh released lock");
    }

    #[tokio::test]
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    async fn remote_refresh_without_marker_does_not_open_an_epoch() {
        let storage = memory_storage();
        let before = publish(&storage, "remote-refresh").await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, axum::Router::new()).await.unwrap();
        });
        assert!(matches!(
            orchestration_ledger_freshness(&storage, &before).await,
            LedgerFreshness::Current
        ));
        assert!(
            refresh_remote_lease_expiry(&format!("http://{address}"))
                .await
                .is_err()
        );
        assert!(matches!(
            orchestration_ledger_freshness(&storage, &before).await,
            LedgerFreshness::Current
        ));
        server.abort();
    }

    /// `NEXT_REFRESH` is one slot per process. A test that uses it holds this.
    static REFRESH_SLOT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Log lines written on this thread.
    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Logs {
        fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(line);
            Ok(line.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    async fn lock_record(storage: &ScopedStorage) -> Bytes {
        storage
            .backend()
            .get(orchestration_compaction_lock_path())
            .await
            .expect("lock record")
    }

    /// Whatever else the compactor answers, the caller goes on, sends nothing
    /// else, takes no lock, counts one failure, and logs only a known code and
    /// the status. Only a refused workspace stops it, which the next test covers.
    #[tokio::test]
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    #[allow(clippy::too_many_lines)]
    async fn no_refresh_answer_leads_to_a_lock_or_a_compaction() {
        use axum::http::{Response, StatusCode};

        const SENTINEL: &str = "remote-text-7f3a";
        let _slot = REFRESH_SLOT.lock().await;
        let storage = memory_storage();
        let manifest = publish(&storage, "refresh-answers").await;
        let lock = lock_record(&storage).await;
        let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(true);

        let cases: Vec<(u16, Vec<&str>, &str)> = vec![
            (204, vec!["disabled"], "disabled"),
            (204, vec!["already_selected"], "already_selected"),
            (204, vec!["published"], "published"),
            (409, vec!["worker_pull"], "worker_pull"),
            (500, vec!["load_failed"], "load_failed"),
            (500, vec!["lock_contended"], "lock_contended"),
            (500, vec!["lock_failed"], "lock_failed"),
            (409, vec!["lock_failed"], "lock_failed"),
            (500, vec!["publish_unconfirmed"], "publish_unconfirmed"),
            (500, vec!["not_visible"], "not_visible"),
            // No code: an older compactor, a proxy, or a refused caller.
            (204, vec![], "unclassified"),
            (401, vec![], "unclassified"),
            (404, vec![], "unclassified"),
            (500, vec![], "unclassified"),
            // Unknown, malformed, duplicate, or contradicting the status.
            (500, vec![SENTINEL], "unclassified"),
            (500, vec![""], "unclassified"),
            (500, vec!["LOCK_FAILED"], "unclassified"),
            (500, vec!["lock_failed, lock_failed"], "unclassified"),
            (500, vec!["lock_failed", "lock_failed"], "unclassified"),
            (500, vec!["lock_failed", SENTINEL], "unclassified"),
            (500, vec!["published"], "unclassified"),
            (204, vec!["lock_failed"], "unclassified"),
            (200, vec!["published"], "unclassified"),
            (304, vec!["load_failed"], "unclassified"),
            (401, vec!["lock_failed"], "unclassified"),
            (500, vec!["worker_pull"], "unclassified"),
        ];
        for (status, codes, logged) in cases {
            let mut answer = Response::builder()
                .status(status)
                .header("x-detail", SENTINEL);
            for code in &codes {
                answer = answer.header(LEASE_EXPIRY_REFRESH_HEADER, *code);
            }
            // The shape a compactor uses for its own errors.
            let body = if matches!(status, 200 | 204 | 304) {
                String::new()
            } else {
                format!(r#"{{"error":"permission denied {SENTINEL}"}}"#)
            };
            let answer = Arc::new(std::sync::Mutex::new(Some(answer.body(body).unwrap())));
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = requests.clone();
            let app = axum::Router::new().fallback(move |uri: axum::http::Uri| {
                seen.lock().unwrap().push(uri.path().to_owned());
                let answer = answer.lock().unwrap().take();
                async move {
                    answer.unwrap_or_else(|| {
                        Response::builder()
                            .status(StatusCode::IM_A_TEAPOT)
                            .body(String::new())
                            .unwrap()
                    })
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let metrics = recorder.handle();
            let logs = Logs::default();
            let writer = logs.clone();
            NEXT_REFRESH.store(0, AtomicOrdering::Relaxed);

            {
                let _recorder = metrics::set_default_local_recorder(&recorder);
                let _logs = tracing::subscriber::set_default(
                    tracing_subscriber::fmt()
                        .with_ansi(false)
                        .with_writer(move || writer.clone())
                        .finish(),
                );
                let refreshed =
                    refresh_lease_expiry_support(&storage, &compactor, Some(&url), &manifest)
                        .await
                        .expect("an ordinary failure does not stop the caller");
                // A success status only means that the state was loaded again.
                assert_eq!(
                    refreshed.is_some(),
                    matches!(status, 200 | 204),
                    "{status} {codes:?}"
                );
            }

            server.abort();
            assert_eq!(
                *requests.lock().unwrap(),
                ["/internal/refresh-fold-capability"],
                "{status} {codes:?}"
            );
            assert_eq!(
                lock_record(&storage).await,
                lock,
                "{status} {codes:?} changed the lock"
            );
            let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            assert!(
                logs.contains(&format!("{logged} (status {status})")),
                "{status} {codes:?}: {logs}"
            );
            assert!(!logs.contains(SENTINEL), "{status} {codes:?}: {logs}");
            assert!(!logs.contains("permission"), "{status} {codes:?}: {logs}");
            assert!(
                metrics
                    .render()
                    .lines()
                    .any(|line| line == "arco_flow_lease_expiry_refresh_failed_total 1"),
                "{status} {codes:?}: {}",
                metrics.render()
            );
        }
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current
        );
    }

    /// A refused workspace stops the caller, in fixed words. One request a minute
    /// is enough, and the passes that send none are refused too.
    #[tokio::test]
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    async fn a_protected_refresh_answer_stops_every_pass() {
        let _slot = REFRESH_SLOT.lock().await;
        for refusal in WorkspaceRefusal::ALL {
            assert_refresh_refusal_stops_every_pass(refusal).await;
        }
    }

    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    async fn assert_refresh_refusal_stops_every_pass(refusal: WorkspaceRefusal) {
        const SENTINEL: &str = "remote-text-7f3a";
        let storage = memory_storage();
        let manifest = publish(&storage, "protected-answer").await;
        let lock = lock_record(&storage).await;
        let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(true);
        let requests = Arc::new(AtomicU64::new(0));
        let counter = requests.clone();
        let app = axum::Router::new().fallback(move || {
            counter.fetch_add(1, AtomicOrdering::SeqCst);
            async move {
                crate::service::flow_conflict_response_with_code(refusal.code(), SENTINEL)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        NEXT_REFRESH.store(0, AtomicOrdering::Relaxed);

        for pass in 0..3 {
            let error = refresh_lease_expiry_support(&storage, &compactor, Some(&url), &manifest)
                .await
                .expect_err("the compactor refused the workspace");
            // A repeated refusal has the reason of the first one.
            assert_eq!(error.workspace_refusal(), Some(refusal), "{error:?}");
            assert!(error.to_string().starts_with(refusal.words()), "{error}");
            assert!(!error.to_string().contains(SENTINEL), "{error}");
            // Only the first one is fresh, and the words are added once.
            let repeated = error.to_string().matches(REPEATED_REFUSAL).count();
            assert_eq!(repeated, usize::from(pass > 0), "{error}");
        }
        assert_eq!(requests.load(AtomicOrdering::SeqCst), 1);

        // The wait belongs to one workspace at one address, and it ends.
        let other = ScopedStorage::new(storage.backend().clone(), "tenant", "other").unwrap();
        let refused = refresh_lease_expiry_support(&other, &compactor, Some(&url), &manifest);
        assert!(refused.await.is_err());
        assert_eq!(requests.load(AtomicOrdering::SeqCst), 2);
        let target = ("tenant".to_owned(), "workspace".to_owned(), url);
        let asked = Instant::now();
        assert!(remembered_refusal(&target, asked).is_some());
        assert!(remembered_refusal(&target, asked + REFUSED_REFRESH_WAIT).is_none());
        server.abort();
        assert_eq!(lock_record(&storage).await, lock);
    }

    /// An answer that contradicts itself, or names no code, must not stop the passes for a minute.
    #[tokio::test]
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    async fn a_refresh_answer_without_one_code_is_not_remembered() {
        let _slot = REFRESH_SLOT.lock().await;
        let race = crate::error::CONCURRENT_PUBLISH_CODE;
        let damaged = WorkspaceRefusal::Damaged.code();
        let two = |first: &str, last: &str| {
            format!(r#"{{"code":"{first}","message":"refused","code":"{last}"}}"#)
        };
        for sent in [
            two(race, damaged),
            two(damaged, race),
            format!(r#"["{damaged}","refused"]"#),
            format!(r#"["{race}","race"]"#),
        ] {
            let storage = memory_storage();
            let manifest = publish(&storage, "ambiguous-answer").await;
            let compactor =
                MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(true);
            let requests = Arc::new(AtomicU64::new(0));
            let counter = requests.clone();
            let body = sent.clone();
            let app = axum::Router::new().fallback(move || {
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                let body = body.clone();
                async move { (axum::http::StatusCode::CONFLICT, body) }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            NEXT_REFRESH.store(0, AtomicOrdering::Relaxed);

            let refreshed =
                refresh_lease_expiry_support(&storage, &compactor, Some(&url), &manifest).await;
            assert!(matches!(refreshed, Ok(None)), "{sent}");
            assert_eq!(requests.load(AtomicOrdering::SeqCst), 1);
            let target = ("tenant".to_owned(), "workspace".to_owned(), url);
            assert!(remembered_refusal(&target, Instant::now()).is_none());
            server.abort();
        }
    }

    /// A redirect target is chosen by the remote side too.
    #[tokio::test]
    #[cfg(any(feature = "gcp", feature = "test-utils", feature = "http-client"))]
    async fn a_refresh_transport_error_does_not_quote_the_remote_side() {
        use axum::http::{StatusCode, header::LOCATION};

        let app = axum::Router::new().fallback(|| async {
            (
                StatusCode::TEMPORARY_REDIRECT,
                [(LOCATION, "/remote-text-7f3a")],
            )
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let error = refresh_remote_lease_expiry(&url)
            .await
            .expect_err("an endless redirect")
            .to_string();

        server.abort();
        assert!(error.contains("got no response"), "{error}");
        assert!(!error.contains("remote-text-7f3a"), "{error}");
    }

    /// Without a remote compactor the controller publishes the marker itself,
    /// at most once a minute, and only where it is missing.
    #[tokio::test]
    async fn an_in_process_refresh_publishes_once_and_then_waits() {
        let _slot = REFRESH_SLOT.lock().await;
        let storage = memory_storage();
        let before = publish(&storage, "in-process-refresh").await;
        let off = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
        let on = off.clone().with_lease_expiry_fold_support(true);
        NEXT_REFRESH.store(0, AtomicOrdering::Relaxed);

        let lock = lock_record(&storage).await;
        assert!(
            refresh_lease_expiry_support(&storage, &off, None, &before)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(lock_record(&storage).await, lock);

        let (after, _) = refresh_lease_expiry_support(&storage, &on, None, &before)
            .await
            .unwrap()
            .expect("the marker is published");
        assert!(manifest_supports(&after, LEASE_EXPIRY_V1));

        // The minute is not over, and then the marker is there.
        let lock = lock_record(&storage).await;
        for manifest in [&before, &after] {
            assert!(
                refresh_lease_expiry_support(&storage, &on, None, manifest)
                    .await
                    .unwrap()
                    .is_none()
            );
            NEXT_REFRESH.store(0, AtomicOrdering::Relaxed);
        }
        assert_eq!(lock_record(&storage).await, lock);
    }

    #[tokio::test]
    async fn disabled_compactor_publishes_empty_fenced_epoch() {
        let storage = memory_storage();
        let before = publish(&storage, "disabled-refresh").await;
        let guard = acquire(&storage).await;
        MicroCompactor::new(storage.clone())
            .with_lease_expiry_fold_support(false)
            .compact_events_fenced(
                vec![],
                guard.fencing_token().sequence(),
                orchestration_compaction_lock_path(),
            )
            .await
            .expect("publish fence");
        guard.release().await.expect("release");
        let after = load_manifest(&storage).await;
        assert!(after.epoch > before.epoch);
        assert!(matches!(
            orchestration_ledger_freshness(&storage, &after).await,
            LedgerFreshness::Current
        ));
    }

    /// #337: the flow controller identity may read and create objects but not
    /// list them. A workspace whose last append was published must still be
    /// provably current, at the cost of one read and no listing.
    #[tokio::test]
    async fn ledger_freshness_is_current_after_a_published_append_without_list_permission() {
        let backend = Arc::new(ListDeniedBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("storage");
        MicroCompactor::provision_workspace(
            &ScopedStorage::new(backend.full_access(), "tenant", "workspace").unwrap(),
        )
        .await
        .unwrap();
        let manifest = publish(&storage, "run_published").await;
        backend.take_operations();

        let freshness = orchestration_ledger_freshness(&storage, &manifest).await;

        assert_eq!(freshness, LedgerFreshness::Current);
        assert_eq!(
            backend.take_operations(),
            vec![format!("get {}", orchestration_compaction_lock_path())],
            "the witness must cost exactly one read of the lock record and no listing"
        );
    }

    /// A held lock may cover an append that is not published yet, and an
    /// acquisition released without an append (a cancel that finds nothing to
    /// cancel) leaves the sequence ahead of the epoch. Both are Stale until the
    /// next publish closes the epoch again.
    #[tokio::test]
    async fn ledger_freshness_is_stale_while_the_lock_is_held_and_after_a_no_append_acquisition() {
        let storage = memory_storage();
        let manifest = publish(&storage, "run_published").await;
        let epoch = manifest.epoch;
        assert!(epoch > 0, "a fenced publish stamps the manifest epoch");

        let guard = acquire(&storage).await;
        assert_eq!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::LockHeld {
                lock_sequence: epoch + 1,
                published_epoch: epoch,
            })
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );

        guard.release().await.expect("release");
        assert_eq!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::UnpublishedAcquisition {
                lock_sequence: epoch + 1,
                published_epoch: epoch,
            })
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );

        let manifest = publish(&storage, "run_next").await;
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current,
            "the next publish closes the open epoch"
        );
    }

    /// A writer whose compaction failed or crashed after its append leaves
    /// that append unpublished, so the projection is missing it: Stale.
    #[tokio::test]
    async fn ledger_freshness_is_stale_when_an_appended_batch_was_never_compacted() {
        let storage = memory_storage();
        publish(&storage, "run_published").await;

        let guard = acquire(&storage).await;
        LedgerWriter::new(storage.clone())
            .append(sample_event("run_unpublished"))
            .await
            .expect("append under the lock");
        guard.release().await.expect("release without compacting");

        let manifest = load_manifest(&storage).await;
        assert!(
            matches!(
                ledger_freshness_witness(&storage, &manifest).await,
                Err(WitnessGap::UnpublishedAcquisition { .. })
            ),
            "an acquisition that appended without publishing must stay visible"
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );
    }

    /// The witness fails closed when its one object is malformed, gone, or
    /// unreadable to the caller (the state before a deployment grants the
    /// sweeper read access to the lock object).
    #[tokio::test]
    async fn ledger_freshness_is_stale_when_the_lock_record_is_missing_unreadable_or_malformed() {
        let backend = Arc::new(ListDeniedBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("storage");
        MicroCompactor::provision_workspace(
            &ScopedStorage::new(backend.full_access(), "tenant", "workspace").unwrap(),
        )
        .await
        .unwrap();
        let manifest = publish(&storage, "run_published").await;
        let epoch = manifest.epoch;
        let raw = backend.full_access();
        let lock_path = orchestration_compaction_lock_path();

        raw.put(
            lock_path,
            Bytes::from_static(b"not a lock record"),
            WritePrecondition::None,
        )
        .await
        .expect("corrupt the lock record");
        assert!(matches!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::LockRecordUnreadable { published_epoch, .. }) if published_epoch == epoch
        ));
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );

        raw.delete(lock_path).await.expect("delete the lock record");
        assert_eq!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::LockRecordMissing {
                published_epoch: epoch
            })
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );

        backend.deny_reads_of(lock_path);
        assert!(matches!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::LockRecordUnreadable { published_epoch, .. }) if published_epoch == epoch
        ));
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );
    }

    /// A deleted record restarts at sequence 1 while the published epoch keeps
    /// its value, so the witness is Stale until the sequence climbs back. At
    /// exactly the old epoch it cannot tell a publish from an acquisition that
    /// never published, because neither raises the epoch: one of the reasons
    /// the record must never be deleted.
    #[tokio::test]
    async fn ledger_freshness_is_stale_when_the_lock_sequence_regressed() {
        let storage = memory_storage();
        publish(&storage, "run_first").await;
        let manifest = publish(&storage, "run_second").await;
        assert_eq!(manifest.epoch, 2);

        // What a fresh acquisition leaves behind after the record was deleted.
        let reset = LockInfo {
            holder_id: "after-delete".to_string(),
            expires_at: Utc::now() - chrono::Duration::seconds(1),
            acquired_at: Utc::now() - chrono::Duration::seconds(2),
            sequence_number: 1,
            operation: None,
        };
        storage
            .backend()
            .put(
                orchestration_compaction_lock_path(),
                Bytes::from(serde_json::to_vec(&reset).expect("lock record JSON")),
                WritePrecondition::None,
            )
            .await
            .expect("reset the lock record");
        assert_eq!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::LockSequenceRegressed {
                lock_sequence: 1,
                published_epoch: 2,
            })
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Stale
        );

        acquire(&storage)
            .await
            .release()
            .await
            .expect("release an acquisition that published nothing");
        assert_eq!(
            orchestration_ledger_freshness(&storage, &load_manifest(&storage).await).await,
            LedgerFreshness::Current,
            "at equality after a reset an unpublished acquisition looks like a publish"
        );
    }

    /// The split-services runbook; its `arco_flow_sweeper` storage access
    /// notes tell operators how to rewrite a deleted or corrupted lock record.
    const SPLIT_SERVICES_RUNBOOK: &str =
        include_str!("../../../../docs/runbooks/split-services-topology.md");

    /// The lock record the runbook tells operators to write.
    fn documented_recovery_record() -> &'static str {
        SPLIT_SERVICES_RUNBOOK
            .lines()
            .map(str::trim)
            .find(|line| line.starts_with('{') && line.contains("\"sequenceNumber\""))
            .expect("the split-services runbook documents the lock recovery record")
    }

    /// The runbook's recovery record must be a complete lock record: one that
    /// does not parse fails every acquisition at once, so it would stop every
    /// orchestration append and fenced compaction in the bucket, not only the
    /// witness. Written as an expired lock at one more than the highest
    /// published epoch, it keeps the workspace Stale until its next publish,
    /// and the next writer takes it over.
    #[tokio::test]
    async fn ledger_freshness_recovers_after_the_documented_lock_record_rewrite() {
        assert!(
            serde_json::from_str::<LockInfo>(
                r#"{"expiresAt":"2026-01-01T00:00:00Z","sequenceNumber":2}"#
            )
            .is_err(),
            "an expiry and a sequence alone are not a lock record"
        );

        let storage = memory_storage();
        let manifest = publish(&storage, "run_published").await;
        let epoch = manifest.epoch;
        let lock_path = orchestration_compaction_lock_path();
        storage
            .backend()
            .delete(lock_path)
            .await
            .expect("lose the lock record");

        let documented = documented_recovery_record();
        let parsed: LockInfo = serde_json::from_str(documented)
            .expect("the documented recovery record parses as a lock record");
        assert!(
            parsed.is_expired(),
            "the documented recovery record must already be expired"
        );
        let mut record: serde_json::Value =
            serde_json::from_str(documented).expect("the documented recovery record is JSON");
        record["sequenceNumber"] = serde_json::json!(epoch + 1);
        let written = storage
            .backend()
            .put(
                lock_path,
                Bytes::from(serde_json::to_vec(&record).expect("lock record JSON")),
                WritePrecondition::DoesNotExist,
            )
            .await
            .expect("recreate the lock record");
        assert!(matches!(written, WriteResult::Success { .. }));

        assert_eq!(
            ledger_freshness_witness(&storage, &manifest).await,
            Err(WitnessGap::UnpublishedAcquisition {
                lock_sequence: epoch + 1,
                published_epoch: epoch,
            }),
            "one more than the highest epoch keeps the workspace Stale until it publishes"
        );

        let manifest = publish(&storage, "run_after_recovery").await;
        assert_eq!(
            manifest.epoch,
            epoch + 2,
            "the next writer takes the rewritten record over and publishes under it"
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current
        );
    }

    /// Neither a persisted-only publish nor an unfenced manifest can be
    /// judged, and neither needs a storage call to say so. A workspace with no
    /// fenced publish yet has nothing to repair, so Stale costs nothing there.
    #[tokio::test]
    async fn ledger_freshness_is_stale_for_persisted_only_or_unfenced_publication() {
        let backend = Arc::new(ListDeniedBackend::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("storage");

        let mut persisted_only = OrchestrationManifest::new(Ulid::new().to_string());
        persisted_only.epoch = 7;
        persisted_only.watermarks.last_committed_event_id = Some("01HQ999EVT".to_string());
        persisted_only.watermarks.last_visible_event_id = Some("01HQ123EVT".to_string());
        assert_eq!(
            ledger_freshness_witness(&storage, &persisted_only).await,
            Err(WitnessGap::PersistedOnlyPublish)
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &persisted_only).await,
            LedgerFreshness::Stale
        );

        let unfenced = OrchestrationManifest::new(Ulid::new().to_string());
        assert_eq!(unfenced.epoch, 0);
        assert_eq!(
            ledger_freshness_witness(&storage, &unfenced).await,
            Err(WitnessGap::NoFencedPublish)
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &unfenced).await,
            LedgerFreshness::Stale
        );

        assert!(
            backend.take_operations().is_empty(),
            "neither case may touch storage"
        );
    }

    /// Pins what the witness cannot see, as the maximum-id test did for the
    /// listing it replaced. In both cases a durable event is unfolded while
    /// the witness reports Current. That is why Current only lets
    /// non-destructive repairs run, and why force-failing a RUNNING task still
    /// needs compaction to be current by wall clock (see
    /// `AntiEntropySweeper::scan_with_ledger_freshness`).
    #[tokio::test]
    async fn ledger_freshness_cannot_see_appends_outside_the_lock_protocol() {
        // An append that takes no lock at all.
        let storage = memory_storage();
        let manifest = publish(&storage, "run_published").await;
        LedgerWriter::new(storage.clone())
            .append(sample_event("run_unlocked"))
            .await
            .expect("append without the lock");
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current,
            "an append outside the lock protocol is invisible to the witness"
        );

        // An earlier acquisition's unpublished batch, hidden by a later
        // publish whatever the event-id order.
        let storage = memory_storage();
        publish(&storage, "run_published").await;
        let guard = acquire(&storage).await;
        LedgerWriter::new(storage.clone())
            .append(sample_event("run_hidden"))
            .await
            .expect("append under the lock");
        guard.release().await.expect("release without compacting");
        let manifest = publish(&storage, "run_later").await;

        let (_, state) = MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .expect("load state");
        assert!(
            !state.runs.contains_key("run_hidden"),
            "the earlier batch is still unfolded"
        );
        assert_eq!(
            orchestration_ledger_freshness(&storage, &manifest).await,
            LedgerFreshness::Current,
            "a later publish hides an earlier unpublished batch from the witness"
        );
    }

    /// The lock record sits at the bucket root and is shared by every
    /// workspace there, so another workspace's published acquisition moves
    /// the sequence past this workspace's epoch. This workspace is Stale until
    /// it publishes again, which fails closed.
    #[tokio::test]
    async fn ledger_freshness_is_stale_after_another_workspace_publishes_on_the_shared_lock() {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let this = ScopedStorage::new(backend.clone(), "tenant", "workspace").expect("storage");
        let other = ScopedStorage::new(backend, "tenant", "other-workspace").expect("storage");
        MicroCompactor::provision_workspace(&this).await.unwrap();
        MicroCompactor::provision_workspace(&other).await.unwrap();
        let manifest = publish(&this, "run_this").await;
        let other_manifest = publish(&other, "run_other").await;

        assert_eq!(
            ledger_freshness_witness(&this, &manifest).await,
            Err(WitnessGap::UnpublishedAcquisition {
                lock_sequence: other_manifest.epoch,
                published_epoch: manifest.epoch,
            })
        );
        assert_eq!(
            orchestration_ledger_freshness(&this, &manifest).await,
            LedgerFreshness::Stale
        );
        assert_eq!(
            orchestration_ledger_freshness(&other, &other_manifest).await,
            LedgerFreshness::Current,
            "only the workspace that published last can be current"
        );
    }

    /// The append horizon keeps the fold watermark monotone in practice. The
    /// compactor advances the watermarks only when a batch ends on an id
    /// larger than the last committed one, so a folded id far in the future
    /// would sort above every correctly clocked event after it and freeze
    /// `events_processed_through` and `last_processed_at`. Such an id is
    /// refused at append instead.
    #[tokio::test]
    async fn ledger_append_rejects_event_ids_beyond_the_future_horizon() {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").expect("storage");
        let ledger = LedgerWriter::new(storage.clone());

        let mut far_future = sample_event("run_future");
        let future_ms = u64::try_from((Utc::now() + chrono::Duration::days(30)).timestamp_millis())
            .expect("a future timestamp fits a ULID millisecond");
        far_future.event_id = Ulid::from_parts(future_ms, 1).to_string();

        let error = ledger
            .append(far_future)
            .await
            .expect_err("an out-of-policy future event id must be rejected at append");
        assert!(
            error.to_string().contains("append horizon"),
            "the failure must name the horizon policy: {error}"
        );

        let objects = storage
            .list(FlowPaths::ORCHESTRATION_LEDGER_PREFIX)
            .await
            .expect("list ledger");
        assert!(
            objects.is_empty(),
            "a rejected event must not become durable"
        );
    }
}
