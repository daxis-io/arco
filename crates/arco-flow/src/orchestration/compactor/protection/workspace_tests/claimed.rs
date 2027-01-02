//! Claimed push in a protected workspace, and the check of a caller's own
//! publication.

use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use arco_core::{LockInfo, ObjectMeta, WritePrecondition, WriteResult};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};

use super::*;
use crate::error::ClaimedPushPublishStatus;
use crate::orchestration::compactor::pointer::{
    DecodedPointer, ReadPointer, decode, decode_as, read_as,
};
use crate::orchestration::state::{
    OrchestrationPublicationWitness, validate_selected_orchestration_publication,
};

/// Loses the reply of the second pointer write from now on. The first one is the
/// claim, and the second one the publication.
#[derive(Debug, Clone, Copy)]
struct Loss {
    applied: bool,
    /// When the reservation disappears.
    damage: Option<Damage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Damage {
    WithTheReply,
    /// After the recovery took its lease, and so after the admission for it.
    AfterTheLease,
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Default)]
struct LossyBackend {
    inner: MemoryBackend,
    armed: Mutex<Option<(Loss, usize)>>,
    /// The reservation to remove when the next lease is taken.
    doomed: Mutex<Option<String>>,
}

impl LossyBackend {
    fn lose_publication(&self, loss: Loss) {
        *self.armed.lock().unwrap() = Some((loss, 1));
    }

    fn take_loss(&self, path: &str) -> Option<Loss> {
        let mut armed = self.armed.lock().unwrap();
        if !path.ends_with(orchestration_manifest_pointer_path()) {
            return None;
        }
        let (loss, earlier) = armed.take()?;
        if earlier > 0 {
            *armed = Some((loss, earlier - 1));
            return None;
        }
        Some(loss)
    }
}

#[async_trait]
impl StorageBackend for LossyBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        self.inner.has_non_reusable_version_cas()
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.inner.get_bounded_with_meta(path, max).await
    }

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
        let Some(loss) = self.take_loss(path) else {
            // A released lock and a floor are records that already expired.
            let doomed = if path == orchestration_compaction_lock_path()
                && !serde_json::from_slice::<LockInfo>(&data)
                    .unwrap()
                    .is_expired()
            {
                self.doomed.lock().unwrap().take()
            } else {
                None
            };
            let written = self.inner.put(path, data, precondition).await?;
            if let Some(reservation) = doomed {
                self.inner.delete(&reservation).await?;
            }
            return Ok(written);
        };
        if loss.applied {
            let written = self.inner.put(path, data, precondition).await?;
            assert!(matches!(written, WriteResult::Success { .. }));
        }
        let root = path
            .strip_suffix(orchestration_manifest_pointer_path())
            .unwrap();
        let reservation = format!("{root}{RESERVATION_PATH}");
        match loss.damage {
            Some(Damage::WithTheReply) => self.inner.delete(&reservation).await?,
            Some(Damage::AfterTheLease) => *self.doomed.lock().unwrap() = Some(reservation),
            None => {}
        }
        Err(arco_core::Error::storage("injected: the reply was lost"))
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

/// Puts one event into the ledger and returns its path. Nothing selects it yet.
async fn ledger_only(storage: &ScopedStorage, run_id: &str) -> Vec<String> {
    let event = triggered(run_id);
    let paths = vec![LedgerWriter::event_path(&event)];
    LedgerWriter::new(storage.clone())
        .append(event)
        .await
        .unwrap();
    paths
}

async fn stored(storage: &ScopedStorage) -> DecodedPointer {
    read_as(storage, WorkspaceMode::PROTECTED, ReadPointer::Logical)
        .await
        .unwrap()
        .decoded
}

/// A lease as a push caller takes it, without the checks of its own acquisition.
async fn push_lease(storage: &ScopedStorage) -> LockGuard<dyn StorageBackend> {
    lock(storage)
        .with_acquisition_identity()
        .acquire(DEFAULT_LOCK_TTL, 1)
        .await
        .unwrap()
}

/// Requires that this acquisition published `run_id` into the same history.
async fn assert_published(
    compactor: &MicroCompactor,
    ids: ProtectedIds,
    sequence: u64,
    run_id: &str,
) {
    let pointer = stored(compactor.scoped_storage()).await;
    assert_eq!(pointer.protected, Some(ids), "{run_id}");
    assert_eq!(pointer.claim().unwrap().0.get(), sequence, "{run_id}");
    // The claim wraps the protected form, and never an ordinary pointer.
    let form = ProtectedPointer::decode(&pointer.logical_bytes).unwrap();
    assert_eq!(form.pointer.epoch, sequence);
    let (manifest, state) = compactor.load_state().await.unwrap();
    assert_eq!(manifest.manifest_id, form.pointer.manifest_id);
    assert_eq!(manifest.protected_origin_id, Some(ids.origin_id));
    for capability in protected_capabilities() {
        assert!(manifest_supports(&manifest, &capability), "{capability}");
    }
    assert!(state.runs.contains_key(run_id), "{run_id}");
}

#[tokio::test]
async fn a_claimed_push_keeps_the_ids_and_both_capabilities() {
    let _admission = admit_completion_record();
    let storage = memory();
    let ids = activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let named = protected_capabilities();

    // The first one publishes from the pending pointer.
    for run in ["first", "second"] {
        let paths = ledger_only(&storage, run).await;
        let lease = compactor.acquire_push_compaction_lease().await.unwrap();
        let sequence = lease.fencing_token().sequence();
        let result = compactor
            .compact_events_claimed_requiring(paths, &named, &lease)
            .await
            .unwrap();
        lease.release().await.unwrap();
        assert_eq!(result.events_processed, 1);
        assert_published(&compactor, ids, sequence, run).await;
    }

    let paths = ledger_only(&storage, "renewed").await;
    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    let sequence = lease.fencing_token().sequence();
    let done = compactor
        .compact_events_claimed_renewing_requiring(paths, &named, lease)
        .await
        .unwrap();
    assert_eq!(done.lease.fencing_token().sequence(), sequence);
    done.lease.release().await.unwrap();
    assert_published(&compactor, ids, sequence, "renewed").await;

    // An empty request only claims: the logical pointer stays as it is.
    let before = stored(&storage).await;
    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    compactor
        .compact_events_claimed_requiring(Vec::new(), &named, &lease)
        .await
        .unwrap();
    let after = stored(&storage).await;
    assert_eq!(after.logical_bytes, before.logical_bytes);
    assert_eq!(after.protected, Some(ids));
    assert_eq!(
        after.claim().unwrap().0.get(),
        lease.fencing_token().sequence()
    );
    lease.release().await.unwrap();
}

#[tokio::test]
async fn a_refused_workspace_is_never_claimed() {
    let _admission = admit_completion_record();
    let named = protected_capabilities();
    for (broken, expected, why) in Broken::ALL {
        let storage = broken.build().await;
        let (compactor, _) = protected_component(&storage);
        let check = |result: Result<()>, path: &str| {
            let (advice, message) = refusal(result);
            assert_eq!(advice, expected, "{broken:?}, {path}: {message}");
            assert!(message.contains(why), "{broken:?}, {path}: {message}");
        };
        let before = inventory(&storage).await;
        let lease = compactor.acquire_push_compaction_lease().await;
        check(lease.map(drop), "lease");
        // The floor of the lock was not written either.
        assert_eq!(inventory(&storage).await, before, "{broken:?}");

        let pointer = pointer_bytes(&storage).await;
        let lease = push_lease(&storage).await;
        let claimed = compactor
            .compact_events_claimed_requiring(Vec::new(), &named, &lease)
            .await;
        check(claimed.map(drop), "claimed");
        lease.release().await.unwrap();
        // These two release the lease themselves.
        let lease = push_lease(&storage).await;
        let renewing = compactor
            .compact_events_claimed_renewing_requiring(Vec::new(), &named, lease)
            .await;
        check(renewing.map(drop), "renewing");
        let lease = push_lease(&storage).await;
        let recovering = compactor
            .compact_events_claimed_recovering_requiring(Vec::new(), &named, lease)
            .await;
        check(recovering.map(drop), "recovering");
        assert_eq!(pointer_bytes(&storage).await, pointer, "{broken:?}");
    }
}

#[tokio::test]
async fn a_claimed_push_must_name_the_protection_before_it_claims() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let named = protected_capabilities();
    for selected in [false, true] {
        if selected {
            let paths = ledger_only(&storage, "run").await;
            let lease = push_lease(&storage).await;
            compactor
                .compact_events_claimed_requiring(paths, &named, &lease)
                .await
                .unwrap();
            lease.release().await.unwrap();
        }
        let pointer = pointer_bytes(&storage).await;
        let lease = push_lease(&storage).await;
        let error = compactor
            .compact_events_claimed_requiring(Vec::new(), &BTreeSet::new(), &lease)
            .await
            .expect_err("a request that does not know the protection");
        lease.release().await.unwrap();
        assert!(
            matches!(&error, Error::Core(arco_core::Error::Validation { message })
                if message.contains(COMPLETION_RECORD_V1)),
            "{error:?}"
        );
        assert_eq!(pointer_bytes(&storage).await, pointer);
    }
}

/// An ordinary component refuses a protected pointer inside a claim too.
#[tokio::test]
async fn an_ordinary_component_does_not_claim_a_protected_workspace() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let named = protected_capabilities();
    for claimed in [false, true] {
        if claimed {
            let paths = ledger_only(&storage, "run").await;
            let lease = push_lease(&storage).await;
            compactor
                .compact_events_claimed_requiring(paths, &named, &lease)
                .await
                .unwrap();
            lease.release().await.unwrap();
        }
        let pointer = pointer_bytes(&storage).await;
        let ordinary = MicroCompactor::new(storage.clone());
        let lease = ordinary.acquire_push_compaction_lease().await;
        assert!(matches!(lease, Err(Error::ProtectedWorkspace { .. })));
        let lease = push_lease(&storage).await;
        let result = ordinary
            .compact_events_claimed_requiring(Vec::new(), &named, &lease)
            .await;
        lease.release().await.unwrap();
        assert!(matches!(result, Err(Error::ProtectedWorkspace { .. })));
        assert_eq!(pointer_bytes(&storage).await, pointer);
    }
}

async fn lossy_workspace() -> (Arc<LossyBackend>, MicroCompactor, ProtectedIds) {
    let backend = Arc::new(LossyBackend::default());
    let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
    let ids = activate(&storage).await;
    let (compactor, _) = protected_component(&storage);
    let paths = ledger_only(&storage, "first").await;
    let lease = compactor.acquire_push_compaction_lease().await.unwrap();
    compactor
        .compact_events_claimed_requiring(paths, &protected_capabilities(), &lease)
        .await
        .unwrap();
    lease.release().await.unwrap();
    (backend, compactor, ids)
}

#[tokio::test]
async fn a_lost_publication_reply_is_resolved_in_the_same_history() {
    let _admission = admit_completion_record();
    for applied in [true, false] {
        let (backend, compactor, ids) = lossy_workspace().await;
        let storage = compactor.scoped_storage();
        let paths = ledger_only(storage, "second").await;
        let lease = compactor.acquire_push_compaction_lease().await.unwrap();
        let original = lease.fencing_token().sequence();
        let loss = Loss {
            applied,
            damage: None,
        };
        backend.lose_publication(loss);
        let done = compactor
            .compact_events_claimed_recovering_requiring(paths, &protected_capabilities(), lease)
            .await
            .unwrap();
        let sequence = done.lease.fencing_token().sequence();
        done.lease.release().await.unwrap();
        assert!(sequence > original, "applied {applied}");
        // An applied publication is only acknowledged. Another one is replaced.
        let epoch = if applied { original } else { sequence };
        assert_eq!(done.recovered_publish_epoch, Some(epoch));

        let pointer = stored(storage).await;
        assert_eq!(pointer.protected, Some(ids));
        assert_eq!(pointer.claim().unwrap().0.get(), sequence);
        let (manifest, state) = compactor.load_state().await.unwrap();
        assert_eq!(manifest.manifest_id, done.compaction.manifest_id);
        assert_eq!(manifest.epoch, epoch);
        assert_eq!(manifest.protected_origin_id, Some(ids.origin_id));
        assert_eq!(state.runs.len(), 2, "applied {applied}");
        // The complete history is still there.
        compactor.export_selected_cut().await.unwrap();
    }
}

/// The recovery takes a lease and a claim of its own. Both need an admission. The
/// caller learns the outcome of its publication, and the operator of the damage.
#[tokio::test]
async fn a_recovery_does_not_claim_a_workspace_that_was_damaged_meanwhile() {
    let _admission = admit_completion_record();
    for (applied, damage) in [
        (true, Damage::WithTheReply),
        (false, Damage::WithTheReply),
        (true, Damage::AfterTheLease),
        (false, Damage::AfterTheLease),
    ] {
        let (backend, compactor, _) = lossy_workspace().await;
        let storage = compactor.scoped_storage();
        let paths = ledger_only(storage, "second").await;
        let lease = compactor.acquire_push_compaction_lease().await.unwrap();
        let original = lease.fencing_token().sequence();
        let loss = Loss {
            applied,
            damage: Some(damage),
        };
        backend.lose_publication(loss);
        let logs = Logs::default();
        let writer = logs.clone();
        let logging = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish(),
        );
        let error = compactor
            .compact_events_claimed_recovering_requiring(paths, &protected_capabilities(), lease)
            .await
            .map(drop)
            .expect_err("no reservation");
        drop(logging);
        assert_eq!(*backend.doomed.lock().unwrap(), None);
        // The outcome of the publication is what the caller must know.
        assert!(
            matches!(
                error,
                Error::ClaimedPushPublish {
                    status: ClaimedPushPublishStatus::Unknown,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(stored(storage).await.claim().unwrap().0.get(), original);
        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let step = match damage {
            Damage::WithTheReply => "could not acquire a fresh lease",
            Damage::AfterTheLease => "could not establish takeover",
        };
        assert!(
            logs.lines().any(|line| line.contains(" WARN ")
                && line.contains(step)
                && line.contains(PROTECTED_STATE_DAMAGED)),
            "{damage:?}: {logs}"
        );
    }
}

/// A lenient parser keeps the last of two equal keys.
#[test]
fn a_claim_envelope_with_a_repeated_field_is_refused() {
    let logical = br#"{"bootstrap":"pending-v1"}"#;
    let claim = [("lease_sequence", "7"), ("acquisition_id", r#""a""#)];
    let object = |fields: &[(&str, String)]| {
        let fields: Vec<_> = fields
            .iter()
            .map(|(name, value)| format!(r#""{name}":{value}"#))
            .collect();
        format!("{{{}}}", fields.join(","))
    };
    let claim: Vec<_> = claim.map(|(name, value)| (name, value.to_owned())).into();
    let envelope = |claim: &[(&'static str, String)]| {
        vec![
            ("envelope_version", "1".to_owned()),
            (
                "logical_pointer_base64",
                format!(r#""{}""#, STANDARD.encode(logical)),
            ),
            ("claim", object(claim)),
        ]
    };
    let healthy = envelope(&claim);
    assert!(decode(object(&healthy).into()).unwrap().claim().is_some());

    let mut repeated = Vec::new();
    for field in &healthy {
        repeated.push(object(
            &[&healthy[..], std::slice::from_ref(field)].concat(),
        ));
    }
    for field in &claim {
        let twice = [&claim[..], std::slice::from_ref(field)].concat();
        repeated.push(object(&envelope(&twice)));
    }
    assert_eq!(repeated.len(), 5);
    for text in repeated {
        // The same text is one healthy envelope for a lenient parser.
        let lenient: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            lenient,
            serde_json::from_str::<Value>(&object(&healthy)).unwrap()
        );
        let error = decode(text.clone().into()).expect_err("ordinary mode");
        assert!(matches!(error, Error::Serialization { .. }), "{error:?}");
        assert!(error.refuses_legacy_pointer_effects());
        let protected = decode_as(WorkspaceMode::PROTECTED, text.into());
        assert_eq!(refusal(protected).0, Advice::CheckRecovery);
    }
}

/// An API transaction publishes and then checks its own publication. In protected
/// mode the check must accept what the same component published, also later.
#[tokio::test]
async fn a_component_accepts_its_own_publication_and_an_ordinary_one_does_not() {
    let _admission = admit_completion_record();
    let storage = memory();
    activate(&storage).await;
    let (compactor, ledger) = protected_component(&storage);
    append_events_and_compact(&ledger, None, vec![triggered("earlier")])
        .await
        .unwrap();
    let event = triggered("reviewed");
    let witness =
        OrchestrationPublicationWitness::for_events(std::slice::from_ref(&event)).unwrap();
    let paths = vec![LedgerWriter::event_path(&event)];

    let guard = hold(&storage).await;
    let sequence = guard.fencing_token().sequence();
    let workspace = admit_workspace(&compactor).await.unwrap();
    workspace.append(vec![event]).await.unwrap();
    let commit = workspace
        .compact_fenced(None, paths, &BTreeSet::new(), sequence, None)
        .await
        .unwrap();
    guard.release().await.unwrap();
    let validate = async |compactor: &MicroCompactor| {
        validate_selected_orchestration_publication(
            compactor,
            &commit.manifest_id,
            &commit.manifest_revision,
            sequence,
            commit.delta_id.as_deref(),
            &witness,
        )
        .await
        .map(drop)
    };
    validate(&compactor).await.unwrap();
    append_events_and_compact(&ledger, None, vec![triggered("later")])
        .await
        .unwrap();
    validate(&compactor).await.unwrap();

    let ordinary = validate(&MicroCompactor::new(storage.clone())).await;
    assert!(
        matches!(ordinary, Err(Error::ProtectedWorkspace { .. })),
        "{ordinary:?}"
    );
    // Afterwards, the check refuses like every other entry point.
    let protected = pointer_bytes(&storage).await;
    let selected = ProtectedPointer::decode(&protected).unwrap().pointer;
    let pointer_path = orchestration_manifest_pointer_path();
    let unprotected = serde_json::to_vec_pretty(&selected).unwrap();
    overwrite(&storage, pointer_path, unprotected).await;
    let (advice, message) = refusal(validate(&compactor).await);
    assert_eq!(advice, Advice::CheckRecovery);
    assert!(message.contains("an ordinary one"), "{message}");
    overwrite(&storage, pointer_path, protected).await;
    storage.delete(&selected.manifest_path).await.unwrap();
    let (advice, message) = refusal(validate(&compactor).await);
    assert_eq!(advice, Advice::CheckRecovery);
    assert!(message.contains("is missing"), "{message}");
}
