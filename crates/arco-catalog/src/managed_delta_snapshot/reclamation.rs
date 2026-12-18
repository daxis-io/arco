//! Explicit reclamation of one managed Delta hold on the process-local store.

use std::collections::BTreeSet;

use arco_core::lock::LockGuard;
use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotRef;
use arco_core::{RootStorage, ScopedStorage};
use chrono::{DateTime, Utc};

use super::{
    delta_target, digest, finish, invalid, read_descriptor, record_path,
    supports_local_reader_holds, validate_pin,
};
use crate::error::{CatalogError, Result};
use crate::gc::reachability::{RetainedAuthorityRoots, validate_pin_transition};
use crate::retention_coordination::{
    RETENTION_MUTATION_EPOCH_PATH, RetentionMutationEpoch, RetentionMutationKind,
};
use crate::workspace_io_budget::{SELECTOR_BYTES, WorkspaceIoBudget};
use crate::workspace_snapshot::{
    decode_retention_pin_latest, decode_retention_pin_revision, encode_retention_pin_latest,
    encode_retention_pin_revision, retention_pin_latest_path, retention_pin_revision_path,
};

const KIND: RetentionMutationKind = RetentionMutationKind::ManagedDeltaReaderHoldReclamation;

/// Reclaims the exact pin metadata of one expired managed Delta hold in memory.
///
/// An explicit release remains ineligible through the original deadline. The
/// descriptor and source objects stay outside the delete set. Invoke explicitly
/// with the original accepted plan and snapshot reference.
///
/// # Errors
///
/// Rejects unsupported storage, live holds, unproven evidence and lost fences.
pub async fn reclaim_expired_reader_hold(
    storage: &ScopedStorage,
    plan_id: &str,
    pin: &str,
    reference: &ManagedDeltaSnapshotRef,
) -> Result<usize> {
    reclaim_at(storage, plan_id, pin, reference, Utc::now()).await
}

pub(super) async fn reclaim_at(
    storage: &ScopedStorage,
    plan_id: &str,
    pin: &str,
    reference: &ManagedDeltaSnapshotRef,
    now: DateTime<Utc>,
) -> Result<usize> {
    if !supports_local_reader_holds(storage) {
        return Err(CatalogError::UnsupportedOperation {
            message: "reader hold reclamation requires the offline memory workspace store".into(),
        });
    }
    if !reference.matches_scope(storage) {
        return Err(invalid());
    }
    retention_pin_latest_path(pin)?;
    let mut budget = WorkspaceIoBudget::new();
    let mut finalization = budget.reserve_retention_finalization()?;
    let mut guard = budget
        .acquire_retention_lock(storage.clone(), "reclaim-reader-hold")
        .await?;

    let prepared = async {
        let prior =
            RetentionMutationEpoch::last_reader_hold_reclamation(storage, pin, &mut budget).await?;
        if let Some(operation) = &prior {
            // This successor's lease version fences the previous invocation at
            // the synchronous delete itself. No memory delete remains queued.
            RetentionMutationEpoch::settle_terminal_matching_bounded(
                storage,
                &mut guard,
                KIND,
                &BTreeSet::from([operation.clone()]),
                &mut budget,
            )
            .await?;
        }
        let hold = HoldRecords::read(
            storage,
            plan_id,
            pin,
            reference,
            now,
            prior.as_deref(),
            &mut budget,
        )
        .await?;
        let operation = if hold.versions[0].is_some() {
            hold.operation_id(pin)
        } else {
            prior.ok_or_else(invalid)?
        };
        let epoch = RetentionMutationEpoch::claim_bounded(
            storage.clone(),
            &mut guard,
            KIND,
            &operation,
            &mut budget,
        )
        .await?;
        Ok((hold, epoch))
    }
    .await;
    let (mut hold, mut epoch) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            finalization.release_retention_lock(guard).await?;
            return Err(error);
        }
    };

    let mut deleted = 0;
    let result = async {
        // The claim records the intended versions. Authenticate the same
        // evidence again under the in-flight epoch before any deletion.
        let verified = HoldRecords::read(
            storage,
            plan_id,
            pin,
            reference,
            now,
            Some(epoch.operation_id()),
            &mut budget,
        )
        .await?;
        if hold != verified {
            return Err(invalid());
        }
        hold.check_protection(storage, now, &mut budget).await?;
        for index in 0..hold.paths.len() {
            if hold
                .delete(index, &mut epoch, &mut guard, &mut budget)
                .await?
            {
                deleted += 1;
            }
        }
        Ok(deleted)
    }
    .await;
    if result.is_err() && deleted > 0 {
        // Keep the recovery witness selected until the old pass is reconciled.
        epoch.mark_uncertain();
    }
    finish(guard, epoch, &mut finalization, result).await
}

#[derive(PartialEq, Eq)]
struct HoldRecords {
    // Selector, release revision, original revision.
    paths: [String; 3],
    versions: [Option<String>; 3],
    descriptor_path: String,
    descriptor_version: String,
}

impl HoldRecords {
    async fn read(
        storage: &ScopedStorage,
        plan_id: &str,
        pin: &str,
        reference: &ManagedDeltaSnapshotRef,
        now: DateTime<Utc>,
        prior: Option<&str>,
        budget: &mut WorkspaceIoBudget,
    ) -> Result<Self> {
        let paths = [
            retention_pin_latest_path(pin)?,
            retention_pin_revision_path(pin, 2)?,
            retention_pin_revision_path(pin, 1)?,
        ];
        let (initial_bytes, initial_version) = budget
            .read_exact_stable_record(storage, &paths[2], SELECTOR_BYTES)
            .await?;
        let initial = decode_retention_pin_revision(&initial_bytes)?;
        if initial.pin_id() != pin
            || initial.revision() != 1
            || encode_retention_pin_revision(&initial)?.as_slice() != initial_bytes.as_ref()
            || now <= initial.retained_until()
        {
            return Err(invalid());
        }

        let release = budget
            .read_stable(storage, &paths[1], SELECTOR_BYTES)
            .await?;
        let latest = if let Some((bytes, _)) = &release {
            let latest = decode_retention_pin_revision(bytes)?;
            if encode_retention_pin_revision(&latest)?.as_slice() != bytes.as_ref() {
                return Err(invalid());
            }
            validate_pin_transition(
                &initial,
                &format!("sha256:{}", digest(&initial_bytes)),
                &latest,
            )?;
            latest
        } else {
            initial.clone()
        };
        validate_pin(
            &initial,
            &latest,
            &delta_target(&reference.descriptor_sha256, plan_id),
        )?;
        let selector = budget
            .read_stable(storage, &paths[0], SELECTOR_BYTES)
            .await?;
        if let Some((bytes, _)) = &selector {
            let selected = decode_retention_pin_latest(bytes)?;
            let latest_bytes = release.as_ref().map_or(&initial_bytes, |(bytes, _)| bytes);
            if selected.pin_id() != pin
                || selected.revision() != latest.revision()
                || selected.revision_sha256() != format!("sha256:{}", digest(latest_bytes))
                || encode_retention_pin_latest(&selected)?.as_slice() != bytes.as_ref()
            {
                return Err(invalid());
            }
        }

        let (_, bound, descriptor_version, _) =
            read_descriptor(storage, &reference.descriptor_sha256, budget).await?;
        if &bound != reference {
            return Err(invalid());
        }
        let versions = [
            selector.map(|(_, version)| version),
            release.map(|(_, version)| version),
            Some(initial_version),
        ];
        let hold = Self {
            paths,
            versions,
            descriptor_path: record_path(&reference.descriptor_sha256),
            descriptor_version,
        };
        if hold.versions[0].is_none() && !hold.matches_remainder(pin, prior) {
            return Err(invalid());
        }

        let page = budget
            .list_page(storage, &format!("retention/pins/{pin}/"), None, 4)
            .await?;
        let expected = hold
            .records()
            .filter(|(_, version)| version.is_some())
            .count();
        if page.next_start_after.is_some()
            || page.objects.len() != expected
            || page.objects.iter().any(|object| {
                !hold.records().any(|(path, version)| {
                    path == object.path && version == Some(object.version.as_str())
                })
            })
        {
            return Err(invalid());
        }
        Ok(hold)
    }

    fn records(&self) -> impl Iterator<Item = (&str, Option<&str>)> {
        self.paths
            .iter()
            .zip(&self.versions)
            .map(|(path, version)| (path.as_str(), version.as_deref()))
    }

    fn operation_id(&self, pin: &str) -> String {
        let [selector, release, initial] = self
            .versions
            .each_ref()
            .map(|version| version.as_deref().unwrap_or("-"));
        format!(
            "{pin}.{}.{selector}.{release}.{initial}",
            self.descriptor_version
        )
    }

    // shortcut: recovery uses the last epoch's witness; persist an intent if
    // recovery must survive an unrelated mutation superseding that epoch.
    fn matches_remainder(&self, pin: &str, prior: Option<&str>) -> bool {
        let Some(prior) = prior else { return false };
        let parts = prior.split('.').collect::<Vec<_>>();
        let [prior_pin, descriptor, selector, release, initial] = parts.as_slice() else {
            return false;
        };
        *prior_pin == pin
            && *descriptor == self.descriptor_version
            && *selector != "-"
            && self.versions[1]
                .as_deref()
                .is_none_or(|current| current == *release)
            && self.versions[2].as_deref() == Some(*initial)
    }

    async fn check_protection(
        &self,
        storage: &ScopedStorage,
        now: DateTime<Utc>,
        budget: &mut WorkspaceIoBudget,
    ) -> Result<()> {
        let root = RootStorage::from(storage.clone());
        let mut retained = RetainedAuthorityRoots::new(&root, now);
        while let Some(root) = retained.next_bounded(budget).await? {
            if self.paths.iter().any(|path| {
                root.required_paths.contains(path)
                    || root
                        .protected_prefixes
                        .iter()
                        .any(|prefix| path.starts_with(prefix))
                    || root.authorities.iter().any(|authority| {
                        authority.manifest_path() == path
                            || authority.checkpoint_path() == Some(path.as_str())
                    })
            }) {
                return Err(CatalogError::PreconditionFailed {
                    message: "retained root protects the reader hold metadata".into(),
                });
            }
        }
        Ok(())
    }

    async fn delete(
        &mut self,
        index: usize,
        epoch: &mut RetentionMutationEpoch,
        guard: &mut LockGuard<ScopedStorage>,
        budget: &mut WorkspaceIoBudget,
    ) -> Result<bool> {
        let path = self.paths.get(index).ok_or_else(invalid)?;
        let Some(version) = self.versions.get(index).ok_or_else(invalid)?.as_deref() else {
            return Ok(false);
        };
        epoch.refence_bounded(guard, budget).await?;
        budget.charge_operations(1)?;
        let mutation = epoch.begin_bounded_mutation();
        let witnesses = [
            (
                RETENTION_MUTATION_EPOCH_PATH,
                Some(mutation.epoch().claimed_version()),
            ),
            (
                &self.descriptor_path,
                Some(self.descriptor_version.as_str()),
            ),
            // Check the entire remainder before removing the next element.
            (&self.paths[0], self.versions[0].as_deref()),
            (&self.paths[1], self.versions[1].as_deref()),
            (&self.paths[2], self.versions[2].as_deref()),
        ];
        let outcome = guard
            .delete_memory_if_versions_match(path, version, &witnesses)
            .map_err(Into::into);
        let deleted = mutation.finish(outcome)?;
        if !deleted {
            return Err(CatalogError::CasFailed {
                message: "reader hold reclamation evidence or fence changed".into(),
            });
        }
        *self.versions.get_mut(index).ok_or_else(invalid)? = None;
        Ok(true)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "fixture setup and exact assertions")]
mod tests {
    use super::super::tests::{
        OTHER_PLAN, PLAN, advance_fixture_snapshot, count_exact_protections, fixture,
    };
    use super::super::{
        Descriptor, HOLD_TTL, reader_hold_for_disclosure, release_reader_hold,
        retain_verified_snapshot,
    };
    use super::*;
    use crate::retention_coordination::{
        ArmedReaderHoldDeletion, ExactPinVersion, recover_stale_retention_epoch,
        settled_epoch_version,
    };
    use crate::workspace_snapshot::{
        RETENTION_GC_LOCK_PATH, RetentionPinLatest, RetentionPinRevision,
    };
    use arco_core::WritePrecondition;
    use arco_core::canonical_json::to_canonical_bytes;
    use arco_core::lock::DistributedLock;
    use bytes::Bytes;
    use chrono::TimeDelta;
    use serde_json::Value;
    use std::sync::Arc;

    async fn retain(
        storage: &ScopedStorage,
        descriptor: &Descriptor,
        plan: &str,
    ) -> (ManagedDeltaSnapshotRef, String) {
        retain_verified_snapshot(
            storage,
            plan,
            descriptor.catalog_id,
            descriptor.input_identity.clone(),
            descriptor.objects.clone(),
            None,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn selector_first_reclamation_recovers_after_lost_lease() {
        for removed in [1, 2] {
            let (storage, descriptor, _) = fixture().await;
            let (reference, pin) = retain(&storage, &descriptor, PLAN).await;
            let (_, live) = retain(&storage, &descriptor, OTHER_PLAN).await;
            release_reader_hold(&storage, PLAN, &pin, &reference, None)
                .await
                .unwrap();
            let (original, _) = WorkspaceIoBudget::new()
                .read_pin(&storage, &pin)
                .await
                .unwrap();
            let now = original.retained_until() + TimeDelta::nanoseconds(1);
            let start = reader_hold_for_disclosure(&storage, OTHER_PLAN, &live, &reference, None)
                .await
                .unwrap()
                .unwrap();

            let mut budget = WorkspaceIoBudget::new();
            let mut guard = budget
                .acquire_retention_lock(storage.clone(), "interrupted-reclamation")
                .await
                .unwrap();
            let mut hold =
                HoldRecords::read(&storage, PLAN, &pin, &reference, now, None, &mut budget)
                    .await
                    .unwrap();
            let mut epoch = RetentionMutationEpoch::claim_bounded(
                storage.clone(),
                &mut guard,
                KIND,
                &hold.operation_id(&pin),
                &mut budget,
            )
            .await
            .unwrap();
            hold.check_protection(&storage, now, &mut budget)
                .await
                .unwrap();
            for index in 0..removed {
                assert!(
                    hold.delete(index, &mut epoch, &mut guard, &mut budget)
                        .await
                        .unwrap()
                );
            }
            assert!(storage.head_raw(&hold.paths[0]).await.unwrap().is_none());
            assert!(storage.head_raw(&hold.paths[2]).await.unwrap().is_some());
            assert!(
                reader_hold_for_disclosure(&storage, OTHER_PLAN, &live, &reference, None)
                    .await
                    .is_err()
            );

            let lock = DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH);
            lock.force_break().await.unwrap();
            let lost = hold
                .delete(removed, &mut epoch, &mut guard, &mut budget)
                .await;
            assert!(lost.is_err());
            assert!(finish(guard, epoch, &mut budget, lost).await.is_err());
            assert!(
                settled_epoch_version(&storage, &mut WorkspaceIoBudget::new())
                    .await
                    .is_err()
            );
            assert_eq!(
                reclaim_at(&storage, PLAN, &pin, &reference, now)
                    .await
                    .unwrap(),
                3 - removed
            );
            let end = reader_hold_for_disclosure(&storage, OTHER_PLAN, &live, &reference, None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(start.0, end.0);
            assert_ne!(
                start.1, end.1,
                "buffered reads compare the two observations before disclosure"
            );
            assert!(
                reader_hold_for_disclosure(&storage, PLAN, &pin, &reference, None)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    const OFFLINE_AUTHORITY: &str = "offline-reader-hold-store";

    #[derive(Clone, Copy)]
    struct FakeHistory<'a> {
        path: &'a str,
        // A missing listing is unknown. A missing version within a listing is a delete marker.
        complete_versions: Option<&'a [Option<&'a ExactPinVersion>]>,
    }

    struct FakeVersionAuthority<'a> {
        id: &'static str,
        storage: &'a ScopedStorage,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum InventoryProof {
        ExactTargetsPresent,
        SomeExactVersionsGone,
        FullyReconciled,
    }

    impl FakeVersionAuthority<'_> {
        fn verify(
            &self,
            intent: &ArmedReaderHoldDeletion,
            reopened: &ScopedStorage,
            histories: [FakeHistory<'_>; 3],
        ) -> Result<InventoryProof> {
            if self.id != intent.authority || !self.storage.same_root(reopened) {
                return Err(invalid());
            }
            let mut missing = 0;
            let mut present = 0;
            for ((path, history), target) in
                intent.paths()?.iter().zip(histories).zip(&intent.targets)
            {
                if history.path != path.as_str() {
                    return Err(invalid());
                }
                match (history.complete_versions.ok_or_else(invalid)?, target) {
                    ([], None) => {}
                    ([], Some(_)) => missing += 1,
                    ([Some(version)], Some(target)) if *version == target => present += 1,
                    _ => return Err(invalid()),
                }
            }
            Ok(if missing == 0 {
                InventoryProof::ExactTargetsPresent
            } else if present == 0 {
                InventoryProof::FullyReconciled
            } else {
                InventoryProof::SomeExactVersionsGone
            })
        }
    }

    async fn verified_deletion_intent(
        authority: &FakeVersionAuthority<'_>,
        storage: &ScopedStorage,
        pin: &str,
        reference: &ManagedDeltaSnapshotRef,
        now: DateTime<Utc>,
        budget: &mut WorkspaceIoBudget,
    ) -> (String, ArmedReaderHoldDeletion) {
        assert!(authority.storage.same_root(storage));
        let hold = HoldRecords::read(storage, PLAN, pin, reference, now, None, budget)
            .await
            .unwrap();
        hold.check_protection(storage, now, budget).await.unwrap();
        let mut targets = [None, None, None];
        for ((path, expected_version), target) in hold.records().zip(&mut targets) {
            let record = budget
                .read_stable(storage, path, SELECTOR_BYTES)
                .await
                .unwrap();
            assert_eq!(
                record.as_ref().map(|(_, version)| version.as_str()),
                expected_version
            );
            *target = record.map(|(bytes, version)| ExactPinVersion {
                version,
                sha256: digest(&bytes),
            });
        }
        (
            hold.operation_id(pin),
            ArmedReaderHoldDeletion {
                authority: authority.id.into(),
                tenant: storage.tenant_id().into(),
                workspace: storage.workspace_id().into(),
                pin: pin.into(),
                descriptor_sha256: reference.descriptor_sha256.clone(),
                targets,
            },
        )
    }

    fn assert_fake_version_evidence(
        intent: &ArmedReaderHoldDeletion,
        authority: &FakeVersionAuthority<'_>,
        reopened: &ScopedStorage,
    ) {
        let [selector, release, initial] = intent.paths().unwrap();
        let [current, no_release, original] = intent.targets.each_ref().map(Option::as_ref);
        assert_eq!(no_release, None);
        let old = ExactPinVersion {
            version: "earlier-selector-incarnation".into(),
            sha256: "00".repeat(32),
        };
        let other_storage = ScopedStorage::new(
            Arc::new(arco_core::MemoryBackend::new()),
            reopened.tenant_id(),
            reopened.workspace_id(),
        )
        .unwrap();
        let wrong_id = FakeVersionAuthority {
            id: "other-authority",
            storage: authority.storage,
        };
        let wrong_root = FakeVersionAuthority {
            id: authority.id,
            storage: &other_storage,
        };
        let matching = [current];
        let previous = [Some(&old)];
        let multiple = [current, Some(&old)];
        let marker = [None];
        let initial_history = [original];
        let evidence = |source: &FakeVersionAuthority<'_>, selector_versions, initial_versions| {
            source.verify(
                intent,
                reopened,
                [
                    FakeHistory {
                        path: &selector,
                        complete_versions: selector_versions,
                    },
                    FakeHistory {
                        path: &release,
                        complete_versions: Some(&[]),
                    },
                    FakeHistory {
                        path: &initial,
                        complete_versions: Some(initial_versions),
                    },
                ],
            )
        };
        let inspect = |selector_versions| evidence(authority, selector_versions, &initial_history);
        assert_eq!(
            inspect(Some(&matching)).unwrap(),
            InventoryProof::ExactTargetsPresent
        );
        for unproven in [
            Some(previous.as_slice()),
            Some(multiple.as_slice()),
            Some(marker.as_slice()),
            None,
        ] {
            assert!(inspect(unproven).is_err());
        }
        assert!(evidence(&wrong_id, Some(&[]), &initial_history).is_err());
        assert!(evidence(&wrong_root, Some(&[]), &initial_history).is_err());
        assert_eq!(
            inspect(Some(&[])).unwrap(),
            InventoryProof::SomeExactVersionsGone
        );
        assert_eq!(
            evidence(authority, Some(&[]), &[]).unwrap(),
            InventoryProof::FullyReconciled
        );
    }

    async fn assert_generic_recovery_preserves(
        storage: &ScopedStorage,
        operation_id: &str,
        budget: &mut WorkspaceIoBudget,
    ) {
        let before = storage
            .get_raw(RETENTION_MUTATION_EPOCH_PATH)
            .await
            .unwrap();
        let mut successor = budget
            .acquire_retention_lock(storage.clone(), "takeover")
            .await
            .unwrap();
        let claim = RetentionMutationEpoch::claim_bounded(
            storage.clone(),
            &mut successor,
            KIND,
            operation_id,
            budget,
        )
        .await;
        assert!(
            matches!(claim, Err(CatalogError::PreconditionFailed { message })
            if message == "a retention mutation epoch is already in flight")
        );
        let settlement = RetentionMutationEpoch::settle_terminal_matching_bounded(
            storage,
            &mut successor,
            KIND,
            &BTreeSet::from([operation_id.to_owned()]),
            budget,
        )
        .await;
        assert!(
            matches!(settlement, Err(CatalogError::Validation { message })
            if message == "generic settlement cannot clear an armed retention intent")
        );
        budget.release_retention_lock(successor).await.unwrap();
        let recovery = recover_stale_retention_epoch(
            &storage.clone().into(),
            "operator supplied no exact evidence",
        )
        .await;
        assert!(matches!(recovery, Err(CatalogError::Validation { message })
            if message == "armed reader hold deletion requires exact reconciliation"));
        assert_eq!(
            storage
                .get_raw(RETENTION_MUTATION_EPOCH_PATH)
                .await
                .unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn armed_reader_hold_deletion_blocks_recovery_and_preserves_live_s1() {
        let (storage, descriptor, paths) = fixture().await;
        let (s1, pin) = retain(&storage, &descriptor, PLAN).await;
        let (_, live) = retain(&storage, &descriptor, OTHER_PLAN).await;
        let s2 = advance_fixture_snapshot(&storage, &descriptor, &s1).await;
        assert_eq!(s2.delta_version, s1.delta_version + 1);
        assert_ne!(s1.descriptor_sha256, s2.descriptor_sha256);
        let mut budget = WorkspaceIoBudget::new();
        let (expired, _) = budget.read_pin(&storage, &pin).await.unwrap();
        let now = expired.retained_until() + TimeDelta::nanoseconds(1);
        let mut guard = budget
            .acquire_retention_lock(storage.clone(), "arm-deletion")
            .await
            .unwrap();
        let authority = FakeVersionAuthority {
            id: OFFLINE_AUTHORITY,
            storage: &storage,
        };
        let (operation_id, intent) =
            verified_deletion_intent(&authority, &storage, &pin, &s1, now, &mut budget).await;
        assert_fake_version_evidence(&intent, &authority, &storage);
        let mut epoch = RetentionMutationEpoch::claim_bounded(
            storage.clone(),
            &mut guard,
            KIND,
            &operation_id,
            &mut budget,
        )
        .await
        .unwrap();
        let mut mutation = epoch.begin_bounded_mutation();
        mutation
            .arm_reader_hold_deletion(intent.clone(), &mut guard, &mut budget)
            .await
            .unwrap();
        mutation.finish(Ok(())).unwrap();
        drop(epoch);
        budget.release_retention_lock(guard).await.unwrap();

        let reopened =
            ScopedStorage::new(storage.backend().clone(), &s1.tenant, &s1.workspace).unwrap();
        let mut budget = WorkspaceIoBudget::new();
        assert_generic_recovery_preserves(&reopened, &operation_id, &mut budget).await;
        let selected = RetentionMutationEpoch::read_armed_reader_hold_deletion(
            &reopened,
            &operation_id,
            &mut budget,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(selected, intent);
        assert_fake_version_evidence(&selected, &authority, &reopened);
        let reclamation = reclaim_at(&reopened, PLAN, &pin, &s1, now).await;
        assert!(
            matches!(reclamation, Err(CatalogError::Validation { message })
            if message == "generic settlement cannot clear an armed retention intent")
        );
        assert_eq!(
            verified_deletion_intent(&authority, &reopened, &pin, &s1, now, &mut budget).await,
            (operation_id, selected)
        );

        let protected = paths
            .into_iter()
            .chain([record_path(&s1.descriptor_sha256)])
            .collect();
        assert_eq!(
            count_exact_protections(&reopened.clone().into(), now, &s1, &protected).await,
            1
        );
        assert!(
            reader_hold_for_disclosure(&reopened, OTHER_PLAN, &live, &s1, None)
                .await
                .is_err()
        );
    }

    async fn assert_bad_predecessor_is_retained(
        storage: &ScopedStorage,
        reference: &ManagedDeltaSnapshotRef,
        original: &RetentionPinRevision,
        hold: &HoldRecords,
        now: DateTime<Utc>,
    ) {
        let pin = original.pin_id();
        let selector = &hold.paths[0];
        let release = original.release(2, Utc::now()).unwrap();
        let mut bad_chain: Value = serde_json::to_value(release).unwrap();
        bad_chain["predecessor"]["revision_sha256"] = format!("sha256:{}", "0".repeat(64)).into();
        let bad_chain = to_canonical_bytes(&bad_chain).unwrap();
        let selected = RetentionPinLatest::new(
            pin,
            2,
            &hold.paths[1],
            format!("sha256:{}", digest(&bad_chain)),
        )
        .unwrap();
        storage
            .put_raw(
                &hold.paths[1],
                bad_chain.clone().into(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let selected: Bytes = encode_retention_pin_latest(&selected).unwrap().into();
        storage
            .put_raw(selector, selected.clone(), WritePrecondition::None)
            .await
            .unwrap();
        assert!(
            reclaim_at(storage, PLAN, pin, reference, now)
                .await
                .is_err()
        );
        assert_eq!(storage.get_raw(selector).await.unwrap(), selected);
        assert_eq!(storage.get_raw(&hold.paths[1]).await.unwrap(), bad_chain);
    }

    #[tokio::test]
    async fn reclamation_retains_unproven_or_changed_pin_evidence() {
        let (storage, descriptor, _) = fixture().await;
        let (reference, pin) = retain(&storage, &descriptor, PLAN).await;
        let (original, _) = WorkspaceIoBudget::new()
            .read_pin(&storage, &pin)
            .await
            .unwrap();
        let now = original.retained_until() + TimeDelta::nanoseconds(1);
        let unsupported =
            ScopedStorage::new(Arc::new(storage.clone()), "tenant", "workspace").unwrap();
        assert!(matches!(
            reclaim_at(&unsupported, PLAN, &pin, &reference, now).await,
            Err(CatalogError::UnsupportedOperation { .. })
        ));
        assert!(unsupported.list_meta("").await.unwrap().is_empty());

        let selector = retention_pin_latest_path(&pin).unwrap();
        let bytes = storage.get_raw(&selector).await.unwrap();
        let mut budget = WorkspaceIoBudget::new();
        let mut guard = budget
            .acquire_retention_lock(storage.clone(), "changed-evidence")
            .await
            .unwrap();
        let mut hold = HoldRecords::read(&storage, PLAN, &pin, &reference, now, None, &mut budget)
            .await
            .unwrap();
        let mut epoch = RetentionMutationEpoch::claim_bounded(
            storage.clone(),
            &mut guard,
            KIND,
            &hold.operation_id(&pin),
            &mut budget,
        )
        .await
        .unwrap();
        let replacement = Bytes::from_static(b"unreadable selector");
        storage
            .put_raw(&selector, replacement.clone(), WritePrecondition::None)
            .await
            .unwrap();
        let result = hold.delete(0, &mut epoch, &mut guard, &mut budget).await;
        assert!(matches!(result, Err(CatalogError::CasFailed { .. })));
        assert!(finish(guard, epoch, &mut budget, result).await.is_err());
        assert!(
            reclaim_at(&storage, PLAN, &pin, &reference, now)
                .await
                .is_err()
        );
        assert_eq!(storage.get_raw(&selector).await.unwrap(), replacement);
        assert_eq!(
            storage.get_raw(&hold.paths[2]).await.unwrap(),
            Bytes::from(encode_retention_pin_revision(&original).unwrap())
        );

        storage
            .put_raw(&selector, bytes, WritePrecondition::None)
            .await
            .unwrap();
        assert!(
            reclaim_at(&storage, OTHER_PLAN, &pin, &reference, now)
                .await
                .is_err()
        );
        assert!(storage.head_raw(&selector).await.unwrap().is_some());

        assert_bad_predecessor_is_retained(&storage, &reference, &original, &hold, now).await;

        let (reference, orphan) = retain(&storage, &descriptor, PLAN).await;
        let orphan_selector = retention_pin_latest_path(&orphan).unwrap();
        storage.delete(&orphan_selector).await.unwrap();
        let future = Utc::now() + HOLD_TTL + TimeDelta::seconds(1);
        assert!(
            reclaim_at(&storage, PLAN, &orphan, &reference, future)
                .await
                .is_err()
        );
        assert!(
            storage
                .head_raw(&retention_pin_revision_path(&orphan, 1).unwrap())
                .await
                .unwrap()
                .is_some()
        );
    }
}
