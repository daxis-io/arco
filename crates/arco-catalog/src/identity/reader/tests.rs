//! Freshness, cancellation and refusal cases from #874, using the indexed
//! engine's gated storage adapter so every response is an atomic snapshot.

use arco_core::IdentityStorage;
use arco_core::storage::{StorageBackend, WritePrecondition};
use arco_indexed_state::{Allocation, FIRST_INCARNATION, HEAD};
use bytes::Bytes;
use futures::poll;

use super::*;
use crate::identity::setup::test_root;
use crate::state_store::indexed_capture::test_support::Backend;
use crate::storage_allocation::TenantIdentityProvisioner;

const ALICE: VerifiedSubject<'static> = VerifiedSubject {
    issuer: "issuer",
    claim: "sub",
    subject: "alice",
};

struct Fixture {
    backend: Arc<Backend>,
    reader: IdentityReader,
    // A separate writer must not warm the reader's cache or its HEAD witness.
    writer: Authority,
    head: String,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Arc::new(Backend::default());
        let root = test_root(backend.clone()).await;
        let reader = IdentityReader::open(&root).await.unwrap();
        let storage = IdentityStorage::new(backend.clone(), root.tenant_id()).unwrap();
        let writer = Authority::new(
            storage,
            Allocation::new(root.operation_id(), FIRST_INCARNATION),
        );
        let head = format!("tenant={}/identity/{HEAD}", root.tenant_id());
        backend.counts.reset();
        Self {
            backend,
            reader,
            writer,
            head,
        }
    }

    fn alice(&self) -> Principal {
        Principal {
            id: "alice".into(),
            kind: PrincipalKind::User,
            status: LifecycleState::Active,
            subject: subject_digest(&self.writer, ALICE.issuer, ALICE.claim, ALICE.subject)
                .unwrap(),
        }
    }

    async fn put(&self, key: &str, bytes: Vec<u8>) {
        let mut transaction = self.writer.begin_points().await.unwrap();
        transaction.put(key, bytes).await.unwrap();
        transaction.publish().await.unwrap();
    }

    async fn disable(&self) {
        let principal = Principal {
            status: LifecycleState::Disabled,
            ..self.alice()
        };
        self.put(&principal_key(&principal.id), principal.encode().unwrap())
            .await;
    }

    async fn read(&self) -> Result<IdentityCut> {
        self.reader.read(self.reader.ticket(), &[ALICE]).await
    }

    async fn replace_head(&self, bytes: Bytes) {
        self.backend
            .inner
            .put(&self.head, bytes, WritePrecondition::None)
            .await
            .unwrap();
    }

    async fn pack_new_revision(&self) -> Uuid {
        let operation_id = Uuid::new_v4();
        let metastore = Metastore {
            id: "m".into(),
            operation_id,
        };
        self.put(&metastore_key("m"), metastore.encode().unwrap())
            .await;
        self.writer.pack_with_checkpoint().await.unwrap();
        operation_id
    }
}

#[tokio::test]
async fn neither_an_empty_root_nor_a_nonzero_revision_without_setup_is_ready() {
    let owner = TenantIdentityProvisioner::new(
        Arc::new(Backend::default()),
        Arc::new(Backend::default()),
        "tenant",
        "bucket",
        Uuid::now_v7(),
        "a".repeat(64),
    )
    .unwrap();
    owner.provision().await.unwrap();
    let root = owner.open().await.unwrap();
    assert!(IdentityReader::open(&root).await.is_err());
    let mut tx = root.authority().begin_points().await.unwrap();
    tx.put("principal/alice", vec![1]).await.unwrap();
    tx.publish().await.unwrap();
    assert!(IdentityReader::open(&root).await.is_err());
}

#[tokio::test]
async fn one_pin_for_multiple_sessions_even_at_the_caller_limit() {
    let f = Fixture::new().await;
    f.backend.fail_list.store(true, Ordering::SeqCst);
    let callers = [ALICE; MAX_CALLERS];
    let cut = f.reader.read(f.reader.ticket(), &callers).await.unwrap();
    assert_eq!(cut.revision(), 1);
    for index in 0..MAX_CALLERS {
        assert_eq!(cut.principal(index), Some(&f.alice()));
    }
    assert!(cut.principal(MAX_CALLERS).is_none());
    assert!(
        f.reader
            .read(f.reader.ticket(), &[ALICE; MAX_CALLERS + 1])
            .await
            .is_err()
    );
    // Local identity store: one HEAD and one claim. The registry is separate.
    let [bounded, range, get, head, put, ..] = f.backend.counts.snapshot();
    assert_eq!([bounded, range, get, head, put], [2, 0, 0, 0, 0]);
}

#[tokio::test(start_paused = true)]
async fn readiness_lookups_share_capacity_and_bound_warm_misses() {
    let f = Fixture::new().await;
    let cut = f.read().await.unwrap();
    let operation = Uuid::new_v4();
    let admins = ["alice".to_owned()];
    let misses = vec!["missing".to_owned(); MAX_CHECKPOINT_ROWS + 1];
    f.backend.counts.reset();
    let mut oversized = Box::pin(cut.active_administrator(&misses, "issuer", "sub"));
    assert!(matches!(
        poll!(&mut oversized),
        std::task::Poll::Ready(Err(_))
    ));
    let mut warm =
        Box::pin(cut.active_administrator(&misses[..MAX_CHECKPOINT_ROWS], "issuer", "sub"));
    assert!(poll!(&mut warm).is_pending());
    tokio::time::advance(MAX_WAIT).await;
    assert!(warm.await.is_err());
    assert_eq!(f.backend.counts.snapshot(), [0; 7]);

    let gate = f.backend.gate.lock().await;
    let callers = [ALICE; MAX_CALLERS];
    let mut full = Box::pin(f.reader.read(f.reader.ticket(), &callers));
    assert!(poll!(&mut full).is_pending());
    assert!(cut.registered("m", operation).await.is_err());
    assert!(
        cut.active_administrator(&admins, "issuer", "sub")
            .await
            .is_err()
    );
    drop(full);
    drop(gate);
    assert!(!cut.registered("m", operation).await.unwrap());
    assert!(
        cut.active_administrator(&admins, "issuer", "sub")
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn unknown_disabled_and_wrong_issuer_or_claim_never_resolve() {
    let f = Fixture::new().await;
    let callers = [
        VerifiedSubject {
            issuer: "other",
            ..ALICE
        },
        ALICE,
        VerifiedSubject {
            claim: "email",
            ..ALICE
        },
        VerifiedSubject {
            subject: "bob",
            ..ALICE
        },
    ];
    let cut = f.reader.read(f.reader.ticket(), &callers).await.unwrap();
    assert!(cut.principal(0).is_none());
    assert_eq!(cut.principal(1), Some(&f.alice()));
    assert!(cut.principal(2).is_none());
    assert!(cut.principal(3).is_none());

    let mut admins = vec!["unknown".to_owned(); SESSION_CALLERS];
    admins.push("alice".into());
    assert!(
        !cut.active_administrator(&[], "issuer", "sub")
            .await
            .unwrap()
    );
    assert!(
        !cut.active_administrator(&admins, "issuer", "email")
            .await
            .unwrap()
    );
    assert!(
        !cut.active_administrator(&admins, "other", "sub")
            .await
            .unwrap()
    );
    f.disable().await;
    // Evidence remains bound to the old cut, including readiness queries.
    assert!(
        cut.active_administrator(&admins, "issuer", "sub")
            .await
            .unwrap()
    );
    assert_eq!(f.reader.known_revision(), cut.revision());
    let disabled = f.read().await.unwrap();
    assert_eq!(disabled.revision(), 2);
    assert_eq!(f.reader.known_revision(), 2);
    assert!(disabled.principal(0).is_none());
    assert!(
        !disabled
            .active_administrator(&admins, "issuer", "sub")
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn invalid_subjects_deny_only_their_own_slots_but_a_bad_provider_fails_the_batch() {
    let f = Fixture::new().await;
    let oversized = "x".repeat(513);
    let escaped = "\n".repeat(257);
    let missing = VerifiedSubject {
        subject: "",
        ..ALICE
    };
    let mut callers = [missing; SESSION_CALLERS + 5];
    // Skip an entire session. Preserve absolute result positions in the next.
    callers[SESSION_CALLERS] = ALICE;
    callers[SESSION_CALLERS + 1].subject = &oversized;
    callers[SESSION_CALLERS + 2].subject = &escaped;
    callers[SESSION_CALLERS + 3] = ALICE;
    let cut = f.reader.read(f.reader.ticket(), &callers).await.unwrap();
    for index in 0..callers.len() {
        if index == SESSION_CALLERS || index == SESSION_CALLERS + 3 {
            assert_eq!(cut.principal(index), Some(&f.alice()));
        } else {
            assert!(cut.principal(index).is_none());
        }
    }
    for invalid in [
        VerifiedSubject {
            issuer: "",
            ..ALICE
        },
        VerifiedSubject {
            claim: "",
            ..missing
        },
    ] {
        assert!(
            f.reader
                .read(f.reader.ticket(), &[ALICE, invalid])
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn reservations_require_full_values_and_both_directions() {
    let f = Fixture::new().await;
    let alice = f.alice();
    let binding = Subject {
        issuer: ALICE.issuer.into(),
        claim: ALICE.claim.into(),
        subject: ALICE.subject.into(),
        principal: alice.id.clone(),
    };
    for damaged in [
        Subject {
            issuer: "other".into(),
            ..binding.clone()
        },
        Subject {
            claim: "email".into(),
            ..binding.clone()
        },
        Subject {
            subject: "other".into(),
            ..binding.clone()
        },
        Subject {
            principal: "other".into(),
            ..binding.clone()
        },
    ] {
        f.put(&subject_key(&alice.subject), damaged.encode().unwrap())
            .await;
        assert!(f.read().await.is_err());
        let cut = f.reader.read(f.reader.ticket(), &[]).await.unwrap();
        assert!(
            cut.active_administrator(&["alice".into()], "issuer", "sub")
                .await
                .is_err()
        );
    }
    f.put(&subject_key(&alice.subject), binding.encode().unwrap())
        .await;
    for damaged in [
        Principal {
            id: "other".into(),
            ..alice.clone()
        }
        .encode()
        .unwrap(),
        Principal {
            subject: "a".repeat(64),
            ..alice
        }
        .encode()
        .unwrap(),
        b"{}".to_vec(),
    ] {
        f.put(&principal_key("alice"), damaged).await;
        assert!(f.read().await.is_err());
    }
}

#[tokio::test]
async fn exact_registration_and_warm_packed_reads_survive_maintenance() {
    let f = Fixture::new().await;
    let before = f.read().await.unwrap();
    let operation = f.pack_new_revision().await;
    assert!(!before.registered("m", operation).await.unwrap());
    let after = f.read().await.unwrap();
    assert_eq!(after.revision(), before.revision() + 1);
    assert!(after.registered("m", operation).await.unwrap());
    assert!(!after.registered("m", Uuid::new_v4()).await.unwrap());
    assert!(!after.registered("n", operation).await.unwrap());
    assert!(after.registered("m/n", operation).await.is_err());
    f.backend.counts.reset();
    let warm = f.read().await.unwrap();
    assert_eq!(warm.principal(0), Some(&f.alice()));
    assert!(warm.registered("m", operation).await.unwrap());
    let [bounded, range, get, head, put, ..] = f.backend.counts.snapshot();
    assert_eq!([bounded, range, get, head, put], [2, 0, 0, 0, 0]);
}

#[tokio::test]
async fn a_ticket_from_another_reader_is_rejected_without_storage_io() {
    let left = Fixture::new().await;
    let right = Fixture::new().await;
    assert!(
        left.reader
            .read(right.reader.ticket(), &[ALICE])
            .await
            .is_err()
    );
    assert_eq!(left.backend.counts.snapshot(), [0; 7]);
    let wrong_allocation = right.backend.inner.get(&right.head).await.unwrap();
    left.replace_head(wrong_allocation).await;
    assert!(left.read().await.is_err());
}

#[tokio::test]
async fn share_only_a_request_started_strictly_after_the_ticket() {
    let f = Fixture::new().await;
    let reader = f.reader.clone();
    let before = reader.ticket();
    let gate = f.backend.gate.lock().await;
    let mut first = Box::pin(f.read());
    assert!(poll!(&mut first).is_pending());
    let mut shared = Box::pin(reader.read(before, &[ALICE]));
    assert!(poll!(&mut shared).is_pending());
    let mut later = Box::pin(reader.read(reader.ticket(), &[ALICE]));
    assert!(poll!(&mut later).is_pending());
    drop(gate);

    assert_eq!(first.await.unwrap().revision(), 1);
    assert_eq!(shared.await.unwrap().revision(), 1);
    assert_eq!(f.backend.counts.snapshot().first(), Some(&2));
    f.disable().await;
    let current = later.await.unwrap();
    assert_eq!(current.revision(), 2);
    assert!(current.principal(0).is_none());
}

#[tokio::test]
async fn waiting_callers_share_failure_and_a_later_retry_cannot_use_an_older_success() {
    let f = Fixture::new().await;
    let older = f.reader.ticket();
    assert!(f.read().await.is_ok());
    let healthy = f.backend.inner.get(&f.head).await.unwrap();
    f.backend.inner.delete(&f.head).await.unwrap();
    let before = f.reader.ticket();
    let gate = f.backend.gate.lock().await;
    let mut first = Box::pin(f.read());
    assert!(poll!(&mut first).is_pending());
    let mut second = Box::pin(f.reader.read(before, &[ALICE]));
    assert!(poll!(&mut second).is_pending());
    drop(gate);
    assert!(first.await.is_err());
    f.replace_head(healthy).await;
    assert!(second.await.is_err());
    f.disable().await;
    let retry = f.reader.read(older, &[ALICE]).await.unwrap();
    assert_eq!(retry.revision(), 2);
    assert!(retry.principal(0).is_none());
}

#[tokio::test(start_paused = true)]
async fn the_shared_budget_and_deadline_cover_queueing_and_the_active_refresh() {
    let f = Fixture::new().await;
    let gate = f.backend.gate.lock().await;
    let mut active = Box::pin(f.read());
    assert!(poll!(&mut active).is_pending());
    let callers = [ALICE; MAX_CALLERS - 1];
    let mut waiting = Box::pin(f.reader.read(f.reader.ticket(), &callers));
    assert!(poll!(&mut waiting).is_pending());
    let now = Instant::now();
    assert!(f.read().await.is_err());
    assert_eq!(Instant::now(), now);
    assert!(waiting.await.is_err());
    assert!(active.await.is_err());
    assert_eq!(Instant::now() - now, MAX_WAIT);
    drop(gate);
    assert_eq!(f.read().await.unwrap().revision(), 1);
}

#[tokio::test]
async fn cancelling_a_newer_head_fences_an_older_in_flight_point_read() {
    let f = Fixture::new().await;
    f.pack_new_revision().await;
    let old = f.reader.ticket();
    // Warm the physical verifier, leaving the point reader cold.
    f.reader.read(f.reader.ticket(), &[]).await.unwrap();
    let (held, release) = f.backend.arm("read:indexed/packs/", false);
    let mut resolving = Box::pin(f.read());
    tokio::select! {
        _ = &mut resolving => panic!("expected a cold packed point read"),
        response = held => response.unwrap(),
    }
    let gate = f.backend.gate.lock().await;
    let mut newer = Box::pin(f.read());
    assert!(poll!(&mut newer).is_pending());
    drop(newer);
    drop(gate);
    release.send(()).unwrap();
    assert!(resolving.await.is_err());
    f.disable().await;
    let fresh = f.reader.read(old, &[ALICE]).await.unwrap();
    assert!(fresh.principal(0).is_none());
}

#[tokio::test]
async fn readiness_cannot_use_a_cut_fenced_by_a_failed_or_cancelled_refresh() {
    for cancel in [false, true] {
        let f = Fixture::new().await;
        let first = f.read().await.unwrap();
        let operation = f.pack_new_revision().await;
        let cut = f.reader.read(f.reader.ticket(), &[]).await.unwrap();
        assert!(cut.revision() > first.revision());
        // A successful, independent refresh does not cancel earlier work.
        first.ensure_current().unwrap();

        // Pause a dependent readiness lookup after the reader returned a cut.
        let (held, release) = f.backend.arm("read:indexed/packs/", false);
        let mut pending = Box::pin(cut.registered("m", operation));
        tokio::select! {
            _ = &mut pending => panic!("expected a cold packed registration read"),
            response = held => response.unwrap(),
        }
        if cancel {
            let gate = f.backend.gate.lock().await;
            let mut refresh = Box::pin(f.read());
            assert!(poll!(&mut refresh).is_pending());
            drop(refresh);
            drop(gate);
        } else {
            let healthy = f.backend.inner.get(&f.head).await.unwrap();
            f.backend.inner.delete(&f.head).await.unwrap();
            assert!(f.read().await.is_err());
            f.replace_head(healthy).await;
        }
        assert!(cut.ensure_current().is_err());

        // Recovery may select exactly the same revision. It must never lift
        // the fence on earlier tickets, even if their page checks succeed.
        let fresh = f.reader.read(f.reader.ticket(), &[]).await.unwrap();
        assert_eq!(fresh.revision(), cut.revision());
        release.send(()).unwrap();
        assert!(pending.await.unwrap());
        f.backend.counts.reset();
        assert!(first.ensure_current().is_err());
        assert!(cut.ensure_current().is_err());
        fresh.ensure_current().unwrap();
        assert_eq!(f.backend.counts.snapshot(), [0; 7]);
    }
}

#[tokio::test]
async fn a_cancelled_identity_proof_cannot_let_a_fork_undo_a_disable() {
    let f = Fixture::new().await;
    let base = f.backend.inner.get(&f.head).await.unwrap();
    // Publish the real revision two through the checked binding. The separate
    // writer still has no witness and can model another history from setup.
    let mut tx = f.reader.shared.authority.begin_points().await.unwrap();
    let disabled = Principal {
        status: LifecycleState::Disabled,
        ..f.alice()
    };
    tx.put(&principal_key("alice"), disabled.encode().unwrap())
        .await
        .unwrap();
    tx.publish().await.unwrap();
    let known = f.read().await.unwrap();
    assert_eq!(known.revision(), 2);
    assert!(known.principal(0).is_none());
    let good = f.backend.inner.get(&f.head).await.unwrap();

    // The fork instead registers a metastore at revision two. Hide that
    // root in a pack and move past the revision and sequence already seen.
    f.replace_head(base).await;
    f.pack_new_revision().await;
    let key = principal_key("alice");
    let active = f.alice().encode().unwrap();
    f.put(&key, active.clone()).await;
    let fork = f.backend.inner.get(&f.head).await.unwrap();

    let (held, _release) = f.backend.arm("read:indexed/packs/", false);
    tokio::select! {
        _ = f.read() => panic!("expected a packed ancestry proof"),
        response = held => response.unwrap(),
    }
    assert_eq!(f.reader.known_revision(), 2);
    // Cancellation preserves the observed high-water mark as well as the
    // obligation to prove the genuine revision two against every later pin.
    f.replace_head(good).await;
    assert!(f.read().await.is_err());
    f.replace_head(fork).await;
    assert!(f.read().await.is_err());
    f.put(&key, active).await;
    assert!(f.read().await.is_err());
    assert_eq!(f.reader.known_revision(), 2);
}

#[tokio::test]
async fn a_newer_head_followed_by_a_lost_or_cancelled_pack_read_fences_old_bytes() {
    for cancel in [false, true] {
        let f = Fixture::new().await;
        let before = f.backend.inner.get(&f.head).await.unwrap();
        f.pack_new_revision().await;
        let after = f.backend.inner.get(&f.head).await.unwrap();
        if cancel {
            let (held, _release) = f.backend.arm("read:indexed/packs/", false);
            tokio::select! {
                _ = f.read() => panic!("expected a cold packed root read"),
                response = held => response.unwrap(),
            }
        } else {
            f.backend.fail_range.store(true, Ordering::SeqCst);
            assert!(f.read().await.is_err());
            f.backend.fail_range.store(false, Ordering::SeqCst);
        }
        f.replace_head(before).await;
        assert!(f.read().await.is_err());
        f.replace_head(after).await;
        assert_eq!(f.read().await.unwrap().revision(), 2);
    }
}

#[tokio::test]
async fn a_failed_lookup_cannot_erase_the_rollback_floor() {
    let f = Fixture::new().await;
    let original = f.backend.inner.get(&f.head).await.unwrap();
    f.put(&principal_key("alice"), vec![0]).await;
    assert!(f.read().await.is_err());
    assert_eq!(f.reader.known_revision(), 2);
    f.replace_head(original).await;
    assert!(f.read().await.is_err());
    f.replace_head(Bytes::from_static(b"damaged")).await;
    assert!(f.read().await.is_err());
}
