//! Request-local recovery of a single claimed push publish.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::OnceLock;

use arco_core::{ScopedStorage, StorageBackend, WritePrecondition, lock::LockGuard};
use bytes::Bytes;
use chrono::Utc;
use ulid::Ulid;

use super::{
    ClaimedPushPublishStatus, CompactionResult, CompactionVisibility, Error, MicroCompactor,
    OrchestrationManifest, OrchestrationPublicationWitness, PublicationAuthority,
    PublicationOrigin, Result, next_manifest_id,
};
use crate::orchestration::compactor::pointer::{self, DecodedPointer, ReadPointer, claim};
use crate::orchestration::compactor::protection::parse_protected_manifest;
use crate::orchestration::state::SelectedAncestry;
use crate::paths::{
    orchestration_compaction_lock_path, orchestration_manifest_pointer_path,
    orchestration_manifest_snapshot_path,
};

// shortcut: scan up to 64 snapshots and 4096 events, use an indexed freshness proof for longer histories.
const MAX_PREDECESSOR_SNAPSHOTS: usize = 64;
pub(super) const MAX_PREDECESSOR_EVENTS: usize = 4096;

/// A claimed push acknowledgment and the live lease the caller now owns.
pub struct ClaimedPushAcknowledgment {
    /// The selected logical manifest and its verified physical pointer version.
    pub compaction: CompactionResult,
    /// Logical publish epoch when a fresh lease resolved the original attempt.
    pub recovered_publish_epoch: Option<u64>,
    /// The original or replacement lease held through acknowledgment. The caller owns release.
    pub lease: LockGuard<dyn StorageBackend>,
}

#[derive(Debug)]
pub(super) enum ClaimedPushCompaction {
    Complete(CompactionResult),
    Unverified(ClaimedPushAttempt),
}

/// Opaque evidence from the original PUT of a selected, eventful push.
///
/// Keep this value in the request that owns the batch. It has no durable form
/// and holds no lease or reservation. Process loss leaves the normal pointer
/// and lease protocol in charge of subsequent work.
pub(super) struct ClaimedPushAttempt {
    put: Box<OriginalPushPut>,
    error: Error,
}

impl std::fmt::Debug for ClaimedPushAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaimedPushAttempt")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
impl ClaimedPushAttempt {
    pub(super) const fn error(&self) -> &Error {
        &self.error
    }
}

#[derive(Debug)]
pub(super) struct ClaimedPushResolution {
    pub(super) compaction: CompactionResult,
    pub(super) publish_epoch: u64,
}

pub(super) struct OriginalPushPut {
    pub(super) storage: ScopedStorage,
    pub(super) pointer_path: &'static str,
    // On eligible backends, this value is also the exact effective CAS predicate.
    pub(super) condition: WritePrecondition,
    pub(super) acquisition: (NonZeroU64, String),
    pub(super) predecessor_logical: Bytes,
    pub(super) predecessor_snapshot: Bytes,
    pub(super) delta_id: Option<String>,
    pub(super) candidate_logical: Bytes,
    pub(super) snapshot_path: String,
    pub(super) snapshot_bytes: Bytes,
}

#[derive(Clone, Copy)]
pub(super) enum PushCaptureTarget<'a> {
    Request(&'a OnceLock<OriginalPushPut>),
    Durable(super::DurableAdmission<'a>),
}

#[derive(Clone, Copy)]
pub(super) struct PushCapture<'a> {
    pub(super) target: PushCaptureTarget<'a>,
    pub(super) predecessor_snapshot: Option<&'a Bytes>,
    pub(super) delta_id: Option<&'a str>,
}

impl MicroCompactor {
    /// Runs claimed push compaction with one request-local recovery attempt.
    ///
    /// The lease and exclusive workspace requirements of
    /// [`Self::compact_events_claimed_requiring`] apply, including exclusion of
    /// restore and reclamation throughout the request. Recovery is available
    /// for selected, eventful workspaces with body-bound, non-reusable version
    /// CAS. On ambiguity, this transfers the request to one fresh acquisition
    /// and resolves its original PUT before returning the lease and result.
    /// On error, the call awaits release of any lease it still owns.
    ///
    /// # Errors
    ///
    /// Returns ordinary claimed compaction errors. If the original PUT outcome
    /// cannot be resolved, returns its original typed error. Once the original
    /// condition is sealed, returns any replacement publication error.
    pub async fn compact_events_claimed_recovering_requiring(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        lease: LockGuard<dyn StorageBackend>,
    ) -> Result<ClaimedPushAcknowledgment> {
        let attempt = match self
            .compact_events_claimed_attempt_requiring(event_paths, capabilities, &lease)
            .await
        {
            Ok(attempt) => attempt,
            Err(error) => return Err(release_failed_push(lease, error).await),
        };
        match attempt {
            ClaimedPushCompaction::Complete(compaction) => Ok(ClaimedPushAcknowledgment {
                compaction,
                recovered_publish_epoch: None,
                lease,
            }),
            ClaimedPushCompaction::Unverified(attempt) => {
                if let Err(cause) = lease.release().await {
                    tracing::warn!(%cause, "could not release original claimed push lease");
                    return Err(attempt.error);
                }
                let lease = match self.acquire_push_compaction_lease().await {
                    Ok(lease) => lease,
                    Err(cause) => {
                        self.log_failed_recovery(
                            &cause,
                            "claimed push recovery could not acquire a fresh lease",
                        );
                        return Err(attempt.error);
                    }
                };
                let resolved = match self.resolve_claimed_push(attempt, &lease).await {
                    Ok(resolved) => resolved,
                    Err(error) => return Err(release_failed_push(lease, error).await),
                };
                Ok(ClaimedPushAcknowledgment {
                    compaction: resolved.compaction,
                    recovered_publish_epoch: Some(resolved.publish_epoch),
                    lease,
                })
            }
        }
    }

    pub(super) async fn compact_events_claimed_attempt_requiring(
        &self,
        event_paths: Vec<String>,
        capabilities: &BTreeSet<String>,
        guard: &LockGuard<dyn StorageBackend>,
    ) -> Result<ClaimedPushCompaction> {
        let capture = OnceLock::new();
        let eligible = !event_paths.is_empty()
            && self.storage.scope().workspace_id().is_some()
            && self.storage.backend().has_non_reusable_version_cas();
        match self
            .compact_claimed(
                event_paths,
                capabilities,
                guard,
                eligible.then_some(PushCaptureTarget::Request(&capture)),
            )
            .await
        {
            Ok(result) => Ok(ClaimedPushCompaction::Complete(result)),
            Err(
                error @ Error::ClaimedPushPublish {
                    status:
                        ClaimedPushPublishStatus::Unknown
                        | ClaimedPushPublishStatus::CommittedUnverified { .. },
                    ..
                },
            ) => match capture.into_inner() {
                Some(put) => Ok(ClaimedPushCompaction::Unverified(ClaimedPushAttempt {
                    put: Box::new(put),
                    error,
                })),
                None => Err(error),
            },
            Err(error) => Err(error),
        }
    }

    /// Consumes exact PUT evidence under a fresh lease from the same workspace.
    ///
    /// Release or let the original lease expire, acquire a new lease with
    /// [`Self::acquire_push_compaction_lease`], and hold it through this call.
    /// Recovery either acknowledges the original selection or seals the original
    /// CAS and makes one replacement from the unchanged predecessor. Only the
    /// request holding this value can make that replacement.
    ///
    /// # Errors
    ///
    /// Returns the original outcome if evidence or takeover cannot be verified,
    /// or the replacement error once the original condition has been sealed.
    pub(super) async fn resolve_claimed_push(
        &self,
        attempt: ClaimedPushAttempt,
        guard: &LockGuard<dyn StorageBackend>,
    ) -> Result<ClaimedPushResolution> {
        let ClaimedPushAttempt { put, error } = attempt;
        let (claim, candidate, predecessor) =
            match self.verify_and_claim_attempt(&put, &error, guard).await {
                Ok(resolution) => resolution,
                Err(cause) => {
                    self.log_failed_recovery(
                        &cause,
                        "claimed push recovery could not establish takeover",
                    );
                    return Err(error);
                }
            };
        let events_processed = candidate.publication_witness.as_ref().map_or(0, |witness| {
            u32::try_from(witness.events.len()).unwrap_or(u32::MAX)
        });
        let (manifest, pointer_version) = if let Some(predecessor) = predecessor {
            self.replace_sealed_attempt(candidate, Some(&predecessor), &claim, None)
                .await?
        } else {
            claim
                .verify(&self.storage, &claim.version)
                .await
                .map_err(|cause| {
                    self.log_failed_recovery(
                        &cause,
                        "claimed push recovery could not verify its claim",
                    );
                    error
                })?;
            (candidate, claim.version)
        };
        Ok(ClaimedPushResolution {
            publish_epoch: manifest.epoch,
            compaction: CompactionResult {
                events_processed,
                delta_id: put.delta_id,
                manifest_id: manifest.manifest_id,
                manifest_revision: manifest.revision_ulid,
                pointer_version,
                visibility_status: CompactionVisibility::Visible,
                repair_pending: false,
                // The recovered candidate belongs to an earlier attempt.
                published: false,
            },
        })
    }

    /// Logs why a recovery failed. Its caller gets the outcome of the publication
    /// and never this cause, so a refused workspace is a warning for the operator.
    /// A refusal has no stored text of unbounded length.
    fn log_failed_recovery(&self, cause: &Error, what: &str) {
        match cause {
            Error::ProtectedWorkspaceDamaged { message }
            | Error::WorkspaceRequiresRecreation { message } => {
                tracing::warn!(refusal = %message, "{what}");
            }
            // The text of this error lists every stored manifest.
            Error::MissingManifestPointer { .. } if self.workspace.is_protected() => {
                tracing::warn!(refusal = "the workspace has no pointer", "{what}");
            }
            _ => tracing::debug!(%cause, "{what}"),
        }
    }

    async fn verify_and_claim_attempt<'a>(
        &self,
        put: &OriginalPushPut,
        outcome: &Error,
        guard: &'a LockGuard<dyn StorageBackend>,
    ) -> Result<(
        claim::ClaimedPointer<'a>,
        OrchestrationManifest,
        Option<OrchestrationManifest>,
    )> {
        self.validate_claimed_push_mode()?;
        super::refuse_durable_push_journal(&self.storage).await?;
        let WritePrecondition::MatchesVersion(original_version) = &put.condition else {
            return Err(refused("original PUT has no exact match predicate"));
        };
        let Some(acquisition_id) = guard.acquisition_id() else {
            return Err(refused("replacement lease has no acquisition identity"));
        };
        if !self.storage.same_root(&put.storage)
            || put.pointer_path != orchestration_manifest_pointer_path()
            || !self.storage.backend().has_non_reusable_version_cas()
            || guard.fencing_token().sequence() <= put.acquisition.0.get()
            || acquisition_id.to_string() == put.acquisition.1
        {
            return Err(refused(
                "replacement lease or backend does not bind the original PUT",
            ));
        }
        claim::validate_lock(&self.storage, guard).await?;
        let observed = pointer::read_as(&self.storage, self.workspace, ReadPointer::Claim).await?;
        if observed.decoded.claim() != Some((put.acquisition.0, put.acquisition.1.as_str())) {
            return Err(refused("original acquisition no longer claims the pointer"));
        }
        let observed_version = observed.physical_version.as_deref();
        let applied = observed.decoded.logical_bytes == put.candidate_logical
            && observed_version != Some(original_version);
        match outcome {
            Error::ClaimedPushPublish {
                status: ClaimedPushPublishStatus::Unknown,
                ..
            } if applied
                || (observed_version == Some(original_version)
                    && observed.decoded.logical_bytes == put.predecessor_logical) => {}
            Error::ClaimedPushPublish {
                status: ClaimedPushPublishStatus::CommittedUnverified { pointer_version },
                ..
            } if applied && observed_version == Some(pointer_version) => {}
            _ => {
                return Err(refused(
                    "selected pointer differs from the exact original PUT evidence",
                ));
            }
        }

        let predecessor = if applied {
            None
        } else {
            let event_ids = self
                .verify_push_witness(&self.read_exact_candidate(put).await?, None)
                .await?;
            Some(
                self.prove_batch_fresh(
                    &observed.decoded,
                    Some(&put.predecessor_snapshot),
                    &event_ids,
                    false,
                )
                .await?,
            )
        };
        if self.workspace.is_protected() {
            // Like every claim of a protected workspace, this one follows an admission.
            self.validate_push_predecessor(&observed.decoded).await?;
        }
        let claimed = claim::ClaimedPointer::acquire_for_recovery(
            &self.storage,
            self.workspace,
            guard,
            observed,
        )
        .await?;
        // A successful CAS and body-bound readback at a distinct non-reusable
        // version permanently disable the exact old predicate, even across ABA.
        if claimed.version == *original_version {
            return Err(refused(
                "replacement claim did not invalidate the original PUT",
            ));
        }
        let manifest = self.read_exact_candidate(put).await?;
        if applied {
            self.verify_push_witness(&manifest, None).await?;
        }
        Ok((claimed, manifest, predecessor))
    }

    async fn read_exact_candidate(&self, put: &OriginalPushPut) -> Result<OrchestrationManifest> {
        let decoded = pointer::decode_as(self.workspace, put.candidate_logical.clone())?;
        let proposed = decoded.selected()?;
        let (snapshot, meta) = self
            .storage
            .get_bounded_with_meta(&put.snapshot_path, put.snapshot_bytes.len())
            .await?;
        if snapshot != put.snapshot_bytes
            || meta.size != snapshot.len() as u64
            || proposed.manifest_path != put.snapshot_path
            || put.snapshot_path != orchestration_manifest_snapshot_path(&proposed.manifest_id)
        {
            return Err(refused(
                "canonical staged snapshot differs from the original PUT",
            ));
        }
        let manifest = match decoded.protected {
            Some(ids) => parse_protected_manifest(&snapshot, ids.origin_id, &proposed.manifest_id)?,
            None => {
                super::parse_manifest(&snapshot, |error| Error::serialization(error.to_string()))?
            }
        };
        if manifest.manifest_id != proposed.manifest_id || manifest.epoch != proposed.epoch {
            return Err(refused(
                "staged snapshot identity differs from the original pointer",
            ));
        }
        Ok(manifest)
    }

    pub(super) async fn verify_push_witness(
        &self,
        manifest: &OrchestrationManifest,
        max_event_bytes: Option<usize>,
    ) -> Result<BTreeSet<String>> {
        let witness = manifest
            .publication_witness
            .as_ref()
            .ok_or_else(|| refused("missing exact publication witness"))?;
        let paths = witness
            .events
            .iter()
            .map(|event| event.path.clone())
            .collect::<Vec<_>>();
        let events = self
            .load_compaction_events_with_limit(&paths, None, max_event_bytes)
            .await?;
        let events = events
            .into_iter()
            .map(|(_, event)| event)
            .collect::<Vec<_>>();
        if OrchestrationPublicationWitness::for_events(&events).map_err(Error::serialization)?
            != *witness
        {
            return Err(refused(
                "ledger evidence differs from the exact publication witness",
            ));
        }
        Ok(events.into_iter().map(|event| event.event_id).collect())
    }

    pub(super) async fn prove_batch_fresh(
        &self,
        predecessor: &DecodedPointer,
        expected_head: Option<&Bytes>,
        batch_ids: &BTreeSet<String>,
        bounded: bool,
    ) -> Result<OrchestrationManifest> {
        let mut ancestry = SelectedAncestry::new(&self.storage, predecessor)?;
        let mut head = None;
        let mut remaining_events = MAX_PREDECESSOR_EVENTS;
        for _ in 0..MAX_PREDECESSOR_SNAPSHOTS {
            let Some((_, bytes, manifest)) = ancestry
                .next_with_limit(bounded.then_some(super::durable_push::MAX_SNAPSHOT_BYTES))
                .await?
            else {
                break;
            };
            if head.is_none() {
                if expected_head.is_some_and(|expected| bytes != *expected) {
                    return Err(refused(
                        "predecessor snapshot changed since the original PUT",
                    ));
                }
                head = Some(manifest.clone());
            }
            self.validate_compaction_manifest(&manifest)?;
            let genesis = manifest.previous_manifest_path.is_none();
            if manifest.uses_worker_pull()
                || !manifest.replay.as_ref().is_some_and(|inputs| {
                    inputs.origin == Some(PublicationOrigin::Live)
                        && inputs.from_genesis == genesis
                        && inputs.format_version == 1
                        && inputs.fold_version == 1
                        && inputs.tenant_id == self.storage.tenant_id()
                        && inputs.workspace_id == self.storage.workspace_id()
                })
            {
                return Err(refused(
                    "predecessor history has no complete live-push witness",
                ));
            }
            remaining_events = remaining_events
                .checked_sub(
                    manifest
                        .publication_witness
                        .as_ref()
                        .ok_or_else(|| refused("missing predecessor witness"))?
                        .events
                        .len(),
                )
                .ok_or_else(|| refused("predecessor witness budget exhausted"))?;
            if !self
                .verify_push_witness(
                    &manifest,
                    bounded.then_some(super::durable_push::MAX_EVENT_BYTES),
                )
                .await?
                .is_disjoint(batch_ids)
            {
                return Err(refused("batch overlaps predecessor publication history"));
            }
            if genesis {
                return head.ok_or_else(|| refused("missing predecessor snapshot"));
            }
        }
        Err(refused(
            "could not prove a witnessed genesis within the recovery budget",
        ))
    }

    pub(super) async fn replace_sealed_attempt(
        &self,
        mut candidate: OrchestrationManifest,
        predecessor: Option<&OrchestrationManifest>,
        claim: &claim::ClaimedPointer<'_>,
        capture: Option<PushCapture<'_>>,
    ) -> Result<(OrchestrationManifest, String)> {
        claim.verify(&self.storage, &claim.version).await?;
        let (sequence, _) = claim
            .decoded
            .claim()
            .ok_or_else(|| refused("replacement has no pointer claim"))?;
        // Keep the staged projection and witness. Only the new immutable
        // manifest can be selected, and this path issues at most one PUT.
        candidate.manifest_id =
            next_manifest_id(&candidate.manifest_id).map_err(Error::serialization)?;
        candidate.revision_ulid = Ulid::new().to_string();
        candidate.epoch = sequence.get();
        candidate.published_at = Utc::now();
        let result = self
            .publish_manifest(
                &candidate,
                predecessor,
                &claim.version,
                predecessor.map(|_| claim.decoded.selected()).transpose()?,
                predecessor.map(|_| &claim.decoded.logical_bytes),
                Some(sequence.get()),
                Some(orchestration_compaction_lock_path()),
                Some(PublicationAuthority::ClaimedPush { claim, capture }),
            )
            .await?;
        let version = result
            .pointer_version()
            .ok_or_else(|| refused("replacement publication is unverified"))?;
        Ok((candidate, version.into()))
    }
}

pub(super) async fn release_failed_push(
    lease: LockGuard<dyn StorageBackend>,
    error: Error,
) -> Error {
    if let Err(cause) = lease.release().await {
        tracing::warn!(%cause, "could not release claimed push lease after compaction error");
    }
    error
}

fn refused(message: &str) -> Error {
    arco_core::Error::PreconditionFailed {
        message: message.into(),
    }
    .into()
}
