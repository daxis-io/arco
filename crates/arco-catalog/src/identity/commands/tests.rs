//! Faults cross the storage boundary. Each execute call opens a new owner.
#![allow(clippy::unwrap_used)]

use super::*;
use crate::identity::reader::{IdentityReader, VerifiedSubject};
use crate::identity::records::{
    ADMINISTRATORS, Administrators, Change, ChangeState, Principal, change_key, metastore_key,
    principal_key,
};
use crate::identity::setup::Audit;
use crate::metastore::events::LifecycleState;
use crate::state_store::indexed_capture::test_support::Backend;
use crate::storage_allocation::{ALLOCATION_RECORD, CatalogStorageProvisioner, IDENTITY_CLAIM};
use arco_core::{ControlPlaneScope, ScopedStorage, WritePrecondition};
use arco_indexed_state::HEAD;

const OLD: Uuid = Uuid::from_u128(0x018f0000_0000_7000_8000_00000000000a);
const ATTEMPT: &str = "decision-audit/v1/attempts/";

fn input(command: IdentityCommand) -> IdentityRequest {
    IdentityRequest {
        tenant: "acme".into(),
        operator: "bootstrap".into(),
        issuer: "issuer".into(),
        claim: "sub".into(),
        key: Uuid::now_v7(),
        command,
    }
}

fn setup() -> IdentityRequest {
    input(IdentityCommand::Setup {
        id: "alice".into(),
        kind: PrincipalKind::User,
        subject: "credential-alice".into(),
    })
}

fn onboard(id: &str) -> IdentityRequest {
    input(IdentityCommand::Onboard {
        id: id.into(),
        kind: PrincipalKind::ServicePrincipal,
        subject: format!("credential-{id}"),
    })
}

fn disable(id: &str) -> IdentityRequest {
    input(IdentityCommand::Disable { id: id.into() })
}

fn add(id: &str) -> IdentityRequest {
    input(IdentityCommand::AdministratorAdd { id: id.into() })
}

#[derive(Default)]
struct Fixture {
    registry: Arc<Backend>,
    data: Arc<Backend>,
}

impl Fixture {
    async fn run(&self, command: &IdentityRequest) -> Result<IdentityOutcome> {
        execute(self.registry.clone(), self.data.clone(), "bucket", command).await
    }

    async fn initialized() -> Self {
        let f = Self::default();
        let answer = f.run(&setup()).await.unwrap();
        assert_eq!(answer.revision, 1);
        assert_eq!(answer.key, answer.setup_key);
        assert!(!answer.replayed);
        f
    }

    async fn root(&self) -> AllocatedTenantIdentity {
        TenantIdentityProvisioner::open_ready(
            self.registry.clone(),
            self.data.clone(),
            "acme",
            "bucket",
        )
        .await
        .unwrap()
    }

    async fn pin(&self) -> PointTxn {
        self.root().await.authority().begin_points().await.unwrap()
    }

    async fn at(&self, key: &str) -> Option<Vec<u8>> {
        self.pin().await.get(key).await.unwrap().map(|(v, _)| v)
    }

    async fn provision(&self, id: &str, operation: Uuid) -> ScopedStorage {
        let scope = ControlPlaneScope::workspace_alias("acme", id).unwrap();
        let owner = CatalogStorageProvisioner::new_indexed_metastore(
            self.registry.clone(),
            self.data.clone(),
            &scope,
            "bucket",
            operation,
        )
        .unwrap();
        Box::pin(owner.provision()).await.unwrap();
        ScopedStorage::new(self.data.clone(), "acme", id).unwrap()
    }

    async fn admins(&self) -> Vec<String> {
        Administrators::decode(&self.at(ADMINISTRATORS).await.unwrap())
            .unwrap()
            .principals
    }
}

#[tokio::test]
async fn audit_must_be_acknowledged_before_any_reservation_or_change() {
    let f = Fixture::default();
    let request = setup();
    for lands in [false, true] {
        f.data.lose(ATTEMPT, lands);
        assert!(matches!(
            f.run(&request).await,
            Err(CatalogError::AuditUnavailable)
        ));
        assert_eq!(f.registry.counts.snapshot(), [0; 7]);
        assert!(
            f.data
                .head(&format!("tenant=acme/identity/{HEAD}"))
                .await
                .unwrap()
                .is_none()
        );
    }
    let answer = f.run(&request).await.unwrap();
    assert_eq!(answer.revision, 1);
    let row: Audit =
        serde_json::from_slice(&f.at("audit/00000000000000000001/00").await.unwrap()).unwrap();
    assert_eq!(row.receipt, request.key);
    assert_eq!(row.operation_id.get_version_num(), 8);
    assert_ne!(row.operation_id, request.key);
    let scope = DecisionAuditScope::new(&AuthorityScope::tenant_identity("acme").unwrap());
    let attempt = DurableAuditSink::new(f.data.clone())
        .load_attempt(&scope, &row.request_id)
        .await
        .unwrap();
    assert_eq!(attempt.fields().request_id, row.operation_id.to_string());
    assert_eq!(attempt.fields().principal, "operator:bootstrap");
    f.data.lose(ATTEMPT, true);
    assert!(matches!(
        f.run(&onboard("bob")).await,
        Err(CatalogError::AuditUnavailable)
    ));
    assert_eq!(f.pin().await.base_token().revision(), 1);
    assert!(f.at("principal/bob").await.is_none());
}

#[tokio::test]
async fn expired_setup_needs_its_exact_reservation_and_resumes_across_each_interruption() {
    let f = Fixture::default();
    let mut request = setup();
    request.key = OLD;
    assert!(f.run(&request).await.is_err());
    assert!(
        f.registry
            .head(&format!("tenant=acme/identity/{ALLOCATION_RECORD}"))
            .await
            .unwrap()
            .is_none()
    );

    // Simulate first admission while the UUID was current. Its pending record
    // is the only authority to resume outside the key window.
    let frozen = Frozen::acknowledge(&request, f.data.clone()).await.unwrap();
    let owner = TenantIdentityProvisioner::new(
        f.registry.clone(),
        f.data.clone(),
        "acme",
        "bucket",
        OLD,
        frozen.digest,
    )
    .unwrap();
    f.registry.lose(ALLOCATION_RECORD, true);
    assert!(owner.provision_request(true).await.is_err());
    for (backend, path) in [
        (&f.data, IDENTITY_CLAIM),
        (&f.data, HEAD),
        (&f.registry, ALLOCATION_RECORD),
    ] {
        let mut changed = request.clone();
        changed.operator = "another".into();
        assert!(f.run(&changed).await.is_err());
        backend.lose(path, true);
        assert!(f.run(&request).await.is_err());
    }
    assert_eq!(f.pin().await.base_token().revision(), 0);
    assert!(f.run(&onboard("bob")).await.is_err());
    let mut changed = request.clone();
    changed.issuer = "other".into();
    assert!(f.run(&changed).await.is_err());
    f.data.lose(HEAD, true);
    assert_eq!(f.run(&request).await.unwrap().revision, 1);
    f.run(&onboard("bob")).await.unwrap();
    f.root()
        .await
        .authority()
        .pack_with_checkpoint()
        .await
        .unwrap();
    let replay = f.run(&request).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.revision, 1);
    assert_eq!(f.pin().await.base_token().revision(), 2);
    assert!(f.run(&changed).await.is_err());
    let mut old = onboard("charlie");
    old.key = OLD;
    old.operator = "another".into();
    assert!(matches!(
        f.run(&old).await,
        Err(CatalogError::OutcomeUnavailable { .. })
    ));
}

#[tokio::test]
async fn bounded_validation_precedes_audit_and_reservations_are_permanent() {
    let f = Fixture::default();
    let mut wrong_key = setup();
    wrong_key.key = Uuid::new_v4();
    let mut invalid = setup();
    invalid.claim = "\n".repeat(33);
    for command in [
        wrong_key,
        invalid,
        input(IdentityCommand::Setup {
            id: "bad".into(),
            kind: PrincipalKind::Workload,
            subject: "s".into(),
        }),
        onboard("../outside"),
    ] {
        assert!(matches!(
            f.run(&command).await,
            Err(CatalogError::Validation { .. })
        ));
    }
    assert_eq!(f.data.counts.snapshot(), [0; 7]);
    f.run(&setup()).await.unwrap();
    let onboard_bob = onboard("bob");
    f.run(&onboard_bob).await.unwrap();
    f.run(&disable("bob")).await.unwrap();
    for (id, subject) in [("bob", "unused"), ("mallory", "credential-bob")] {
        assert!(
            f.run(&input(IdentityCommand::Onboard {
                id: id.into(),
                kind: PrincipalKind::User,
                subject: subject.into(),
            }))
            .await
            .is_err()
        );
    }
    let mut collision = onboard_bob.clone();
    collision.command = IdentityCommand::Enable { id: "bob".into() };
    assert!(f.run(&collision).await.is_err());
    assert!(f.run(&onboard_bob).await.unwrap().replayed);
    assert_eq!(f.pin().await.base_token().revision(), 3);
    let reader = IdentityReader::open(&f.root().await).await.unwrap();
    let cut = reader
        .read(
            reader.ticket(),
            &[VerifiedSubject {
                issuer: "issuer",
                claim: "sub",
                subject: "credential-bob",
            }],
        )
        .await
        .unwrap();
    assert!(cut.principal(0).is_none());
}

#[tokio::test]
async fn concurrent_disables_recheck_the_last_administrator_on_the_winning_base() {
    let f = Fixture::initialized().await;
    assert!(f.run(&disable("alice")).await.is_err());
    assert!(
        f.run(&input(IdentityCommand::AdministratorRemove {
            id: "alice".into()
        }))
        .await
        .is_err()
    );
    f.run(&onboard("bob")).await.unwrap();
    f.run(&add("bob")).await.unwrap();
    let root = f.root().await;
    let first = disable("alice");
    let contender = disable("bob");
    let frozen = Frozen::acknowledge(&first, f.data.clone()).await.unwrap();
    let mut admissions = Vec::new();
    let result = Box::pin(identity_commit(
        root.authority(),
        async |txn: &mut PointTxn| {
            admissions.push(txn.base_token().revision());
            let deployment = disable::Deployment {
                registry: f.registry.clone(),
                data: f.data.clone(),
                bucket: "bucket",
            };
            let prepared = frozen.prepare(&root, txn, &deployment).await?;
            // The other command wins after the first read and before publication.
            f.run(&contender).await?;
            Ok(prepared)
        },
    ))
    .await;
    assert!(result.is_err());
    assert_eq!(admissions, [3, 4]);
    assert_eq!(f.admins().await, ["alice"]);
    assert_eq!(f.pin().await.base_token().revision(), 4);
    let change = Change::decode(&f.at(&change_key(4, 0)).await.unwrap()).unwrap();
    assert_eq!(change.principal, "bob");
    assert_eq!(change.state, ChangeState::Pending);
    assert!(change.cursor.is_none());
    assert!(f.at(&change_key(5, 0)).await.is_none());
    let enable = input(IdentityCommand::Enable { id: "bob".into() });
    assert!(f.run(&enable).await.is_err());
    assert!(f.run(&disable("bob")).await.is_err());
    let step = input(IdentityCommand::AdvanceDisable {
        id: "bob".into(),
        revision: 4,
    });
    assert!(!f.run(&step).await.unwrap().pending);
    assert!(f.run(&step).await.unwrap().replayed);
    f.run(&enable).await.unwrap();
    assert_eq!(f.admins().await, ["alice"]);
    assert!(f.run(&contender).await.unwrap().pending);
    let bob = Principal::decode(&f.at("principal/bob").await.unwrap()).unwrap();
    assert_eq!(bob.status, LifecycleState::Active);
}

#[tokio::test]
async fn administrator_limit_allows_eight_and_rejects_a_ninth_without_a_partial_change() {
    let f = Fixture::initialized().await;
    for id in ["b", "c", "d", "e", "f", "g", "h"] {
        f.run(&onboard(id)).await.unwrap();
        f.run(&add(id)).await.unwrap();
    }
    let expected = f.admins().await;
    assert_eq!(expected.len(), 8);
    f.run(&onboard("ninth")).await.unwrap();
    let revision = f.pin().await.base_token().revision();
    assert!(f.run(&add("ninth")).await.is_err());
    assert_eq!(f.pin().await.base_token().revision(), revision);
    assert_eq!(f.admins().await, expected);
    f.run(&disable("b")).await.unwrap();
    f.run(&add("ninth")).await.unwrap();
    assert!(f.admins().await.iter().any(|id| id == "ninth"));
}

#[tokio::test]
async fn metastore_registration_does_not_move_and_workloads_cannot_administer() {
    let f = Fixture::initialized().await;
    f.run(&input(IdentityCommand::Onboard {
        id: "worker".into(),
        kind: PrincipalKind::Workload,
        subject: "job".into(),
    }))
    .await
    .unwrap();
    assert!(f.run(&add("worker")).await.is_err());
    let mut other = add("alice");
    other.claim = "email".into();
    assert!(f.run(&other).await.is_err());
    let register = |operation_id| {
        input(IdentityCommand::RegisterMetastore {
            id: "store".into(),
            operation_id,
        })
    };
    let op = Uuid::now_v7();
    let before = f.pin().await.base_token().revision();
    assert!(f.run(&register(op)).await.is_err());
    f.provision("store", op).await;
    assert!(f.run(&register(Uuid::now_v7())).await.is_err());
    assert_eq!(f.pin().await.base_token().revision(), before);
    let request = register(op);
    let first = f.run(&request).await.unwrap();
    assert!(f.run(&request).await.unwrap().replayed);
    let key = metastore_key("store");
    let original = f.pin().await.get(&key).await.unwrap();
    let next = f.run(&register(op)).await.unwrap();
    assert_eq!(next.setup_key, first.setup_key);
    assert_eq!(f.pin().await.get(&key).await.unwrap(), original);
    assert!(f.run(&register(Uuid::now_v7())).await.is_err());
    let reader = IdentityReader::open(&f.root().await).await.unwrap();
    let cut = reader.read(reader.ticket(), &[]).await.unwrap();
    assert!(cut.registered("store", op).await.unwrap());
}

#[tokio::test]
async fn new_registration_requires_empty_ledger_and_bootstrap_proof() {
    use crate::metastore::ledger::bootstrap::{
        BOOTSTRAP_RECEIPT_PATH, ORPHAN_RECOVERY_RECEIPT_PATH,
    };
    use std::sync::atomic::Ordering;
    let f = Fixture::initialized().await;
    let operation_id = Uuid::now_v7();
    let workspace = f.provision("store", operation_id).await;
    let request = input(IdentityCommand::RegisterMetastore {
        id: "store".into(),
        operation_id,
    });
    let before = f.pin().await.base_token().revision();
    for path in [
        BOOTSTRAP_RECEIPT_PATH,
        ORPHAN_RECOVERY_RECEIPT_PATH,
        "ledger/metastore-latest/watermark.json",
        "ledger/metastore-latest/pending.json",
        "ledger/metastore/event.json",
        "ledger/metastore-sequences/00000000000000000003.event_id",
        "ledger/metastore-intents/00000000000000000003.json",
    ] {
        workspace
            .put_raw(
                path,
                bytes::Bytes::from_static(br#"{"version":1}"#),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert!(f.run(&request).await.is_err(), "{path}");
        workspace.delete(path).await.unwrap();
    }
    f.data.fail_list.store(true, Ordering::SeqCst);
    assert!(f.run(&request).await.is_err());
    assert_eq!(f.pin().await.base_token().revision(), before);
    assert!(f.at(&metastore_key("store")).await.is_none());
    f.data.fail_list.store(false, Ordering::SeqCst);
    assert!(!f.run(&request).await.unwrap().replayed);
}

#[tokio::test]
async fn setup_proof_capture_sees_only_the_original_base_and_never_repins() {
    let f = Fixture::initialized().await;
    f.run(&onboard("bob")).await.unwrap();
    let root = f.root().await;
    let mut txn = root.authority().begin_points().await.unwrap();
    let original = txn.get("principal/bob").await.unwrap().unwrap().0;
    txn.put("principal/bob", vec![0]).await.unwrap();
    f.run(&disable("bob")).await.unwrap();
    f.registry.counts.reset();
    f.data.counts.reset();
    let mut captured = txn.capture_base().unwrap();
    assert_eq!(captured.token(), txn.base_token());
    assert_eq!(captured.token().revision(), 2);
    assert_eq!(
        captured.get_many(&["principal/bob"]).await.unwrap(),
        [Some(original)]
    );
    assert_eq!(captured.work().head_reads, 0);
    assert_eq!(f.registry.counts.snapshot(), [0; 7]);
    assert_eq!(f.data.counts.snapshot(), [0; 7]);
}

#[tokio::test]
async fn lost_reply_reconciles_after_packing_and_detects_a_changed_receipt() {
    let f = Fixture::initialized().await;
    let request = onboard("bob");
    let (accepted, release) = f.data.arm(HEAD, true);
    let mut publication = Box::pin(f.run(&request));
    tokio::select! {
        result = &mut publication => assert!(result.is_err(), "HEAD write expected"),
        reached = accepted => reached.unwrap(),
    }
    f.run(&onboard("eve")).await.unwrap();
    let root = f.root().await;
    root.authority().pack_with_checkpoint().await.unwrap();
    release.send(()).unwrap();
    let selected = publication.await.unwrap();
    assert_eq!(selected.revision, 2);
    assert!(!selected.replayed);
    let replay = f.run(&request).await.unwrap();
    assert_eq!(replay.revision, 2);
    assert!(replay.replayed);
    let actor = root
        .authority()
        .record_digest(RecordDigest::Principal, b"operator:bootstrap");
    let key = format!("receipt/{}/{actor}", request.key.simple());
    let mut txn = root.authority().begin_points().await.unwrap();
    let (bytes, generation, expiry) = txn.get_with_expiry(&key).await.unwrap().unwrap();
    assert_eq!(generation, Some(2));
    txn.put_with_expiry(&key, bytes, expiry.unwrap())
        .await
        .unwrap();
    txn.publish().await.unwrap();
    assert!(f.run(&request).await.is_err());
    assert_eq!(f.pin().await.base_token().revision(), 4);
}

#[tokio::test]
async fn unresolved_submission_fails_without_creating_a_second_effect() {
    let f = Fixture::initialized().await;
    let request = onboard("bob");
    f.data.lose(HEAD, false);
    assert!(matches!(
        f.run(&request).await,
        Err(CatalogError::AmbiguousAuthorityOutcome { .. })
    ));
    assert!(f.at(&principal_key("bob")).await.is_none());
    f.data.lose(HEAD, true);
    let selected = f.run(&request).await.unwrap();
    assert_eq!(selected.revision, 2);
    assert!(f.run(&request).await.unwrap().replayed);
    assert_eq!(f.pin().await.base_token().revision(), 2);
}

#[tokio::test]
async fn progress_requires_the_current_disable_and_its_permanent_audit_after_packing() {
    for key in ["principal/bob", "audit/00000000000000000003/00"] {
        let f = Fixture::initialized().await;
        f.run(&onboard("bob")).await.unwrap();
        let revision = f.run(&disable("bob")).await.unwrap().revision;
        assert_eq!(revision, 3);
        let step = input(IdentityCommand::AdvanceDisable {
            id: "bob".into(),
            revision,
        });
        let mut wrong = step.clone();
        wrong.issuer = "other-issuer".into();
        assert!(f.run(&wrong).await.is_err());
        // Same bytes, wrong generation. Neither an older pending request nor
        // a rewritten audit is proof of the disable we are about to complete.
        let mut txn = f.pin().await;
        let bytes = txn.get(key).await.unwrap().unwrap().0;
        txn.put(key, bytes).await.unwrap();
        txn.publish().await.unwrap();
        f.root()
            .await
            .authority()
            .pack_with_checkpoint()
            .await
            .unwrap();
        assert!(f.run(&step).await.is_err());
        assert_eq!(f.pin().await.base_token().revision(), 4);
        let change = Change::decode(&f.at(&change_key(3, 0)).await.unwrap()).unwrap();
        assert_eq!(change.state, ChangeState::Pending);
    }
}
