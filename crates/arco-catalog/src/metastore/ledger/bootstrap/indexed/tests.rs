//! Operator bootstrap tests use the real tenant command, receipt, ledger and
//! permission publisher. Only the two object stores are test doubles.
#![allow(clippy::unwrap_used, clippy::panic)]

use arco_core::ControlPlaneScope;

use super::*;
use crate::authz::formats::{FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker};
use crate::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use crate::state_store::indexed_capture::test_support::Backend;

const BUCKET: &str = "s3://catalog";
const TENANT: &str = "tenant";
const NAME: &str = "warehouse";

struct Fixture {
    registry: Arc<Backend>,
    data: Arc<Backend>,
    ledger: MetastoreLedger,
    operation: Uuid,
    setup_key: Uuid,
}

fn binding() -> IdentityBinding {
    IdentityBinding::new("issuer", "sub")
}

fn spec() -> BootstrapSpec {
    BootstrapSpec {
        principal: "service".into(),
        break_glass: vec![],
        probe_principals: vec![],
        starter_grants: vec![],
        identity_cut: None,
        binding: Some(binding()),
    }
}

impl Fixture {
    async fn new() -> Self {
        let data = Arc::new(Backend::default());
        let registry = Arc::new(Backend::default());
        let workspace = data.storage(NAME);
        let operation = Uuid::new_v4();
        let mut f = Self {
            registry,
            data,
            ledger: MetastoreLedger::new(workspace.clone())
                .unwrap()
                .published_by_caller(),
            operation,
            setup_key: Uuid::nil(),
        };
        f.owner().provision().await.unwrap();
        activate_ledger_protocol(
            &workspace,
            LedgerDrainAttestation {
                attested_by: "operator".into(),
                deployment_id: "deployment".into(),
                statement: "fresh workspace".into(),
                attested_at_ms: 1,
            },
        )
        .await
        .unwrap();
        let marker = FormatCapabilityMarkerV1::new(
            workspace.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "new root without writers".into(),
                attested_at_ms: 1,
            },
        )
        .unwrap();
        publish_format_marker(&workspace, &marker).await.unwrap();

        f.setup_key = f
            .change(IdentityCommand::Setup {
                id: "operator-admin".into(),
                kind: PrincipalKind::User,
                subject: "operator-subject".into(),
            })
            .await;
        f.change(IdentityCommand::Onboard {
            id: "service".into(),
            kind: PrincipalKind::ServicePrincipal,
            subject: "service-subject".into(),
        })
        .await;
        f
    }

    fn owner(&self) -> CatalogStorageProvisioner {
        CatalogStorageProvisioner::new_indexed_metastore(
            self.registry.clone(),
            self.data.clone(),
            &ControlPlaneScope::workspace_alias(TENANT, NAME).unwrap(),
            BUCKET,
            self.operation,
        )
        .unwrap()
    }

    async fn change(&self, command: IdentityCommand) -> Uuid {
        let request = IdentityRequest {
            tenant: TENANT.into(),
            operator: "operator".into(),
            issuer: "issuer".into(),
            claim: "sub".into(),
            key: Uuid::now_v7(),
            command,
        };
        Box::pin(execute(
            self.registry.clone(),
            self.data.clone(),
            BUCKET,
            &request,
        ))
        .await
        .unwrap()
        .setup_key
    }

    async fn root(&self) -> AllocatedTenantIdentity {
        TenantIdentityProvisioner::open_ready(
            self.registry.clone(),
            self.data.clone(),
            TENANT,
            BUCKET,
        )
        .await
        .unwrap()
    }

    async fn run(&self, spec: &BootstrapSpec, recover: bool) -> Result<BootstrapReport> {
        Box::pin(self.ledger.bootstrap_indexed_metastore(
            spec,
            "operator",
            recover,
            self.registry.clone(),
            BUCKET,
            self.operation,
        ))
        .await
    }

    async fn unbound(&self) -> Result<BootstrapReport> {
        Box::pin(self.ledger.bootstrap_unregistered_metastore(
            &spec(),
            "operator",
            false,
            self.registry.clone(),
            BUCKET,
        ))
        .await
    }

    fn reader(&self) -> MetastoreLedger {
        MetastoreLedger::new(self.data.storage(NAME)).unwrap()
    }

    async fn receipt(&self) -> Receipt {
        self.ledger
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await
            .unwrap()
            .unwrap()
            .record
    }
}

#[tokio::test]
async fn receipt_fixes_the_exact_registration_and_legacy_readers_refuse_it() {
    let f = Fixture::new().await;
    let root = f.root().await;
    let reader = IdentityReader::open(&root).await.unwrap();
    let old = fresh_cut(&reader).await.unwrap();
    let previously_unbound = f.reader();
    assert!(!old.registered(NAME, f.operation).await.unwrap());
    assert!(f.run(&spec(), true).await.is_err());
    let committed = f.run(&spec(), false).await.unwrap();
    let cut = fresh_cut(&reader).await.unwrap();
    assert!(cut.registered(NAME, f.operation).await.unwrap());
    let receipt = f.receipt().await;
    assert_eq!(receipt.version, 2);
    let registration = receipt.indexed_identity.unwrap();
    assert_eq!(registration.setup_key, f.setup_key);
    assert_eq!(registration.metastore_operation, f.operation);
    assert_eq!(registration.revision, cut.revision());
    f.ledger
        .verify_indexed_identity(&root, &cut, f.operation, &binding())
        .await
        .unwrap();
    for (identity, operation, credential) in [
        (&old, f.operation, binding()),
        (&cut, Uuid::new_v4(), binding()),
        (&cut, f.operation, IdentityBinding::new("other", "sub")),
    ] {
        assert!(
            f.ledger
                .verify_indexed_identity(&root, identity, operation, &credential)
                .await
                .is_err()
        );
    }
    assert_eq!(
        f.run(&spec(), true).await.unwrap().receipt_id,
        committed.receipt_id
    );
    assert_eq!(fresh_cut(&reader).await.unwrap().revision(), cut.revision());
    assert!(
        Box::pin(f.ledger.bootstrap_metastore(&spec(), "operator", true))
            .await
            .is_err()
    );

    let publisher = f.owner().open_indexed_catalog().await.unwrap();
    let selected = Box::pin(publisher.publish_permissions()).await.unwrap();
    assert!(previously_unbound.enforcing_state(&selected).await.is_err());
    assert!(f.ledger.enforcing_state(&selected).await.is_err());
    assert!(
        f.ledger
            .fold_permissions(None, &selected, None, f.operation, false)
            .await
            .is_err()
    );
    assert!(
        f.ledger
            .fold_permissions(None, &selected, None, Uuid::new_v4(), true)
            .await
            .is_err()
    );
    assert!(
        f.reader()
            .expect_tenant_identity(Uuid::new_v4())
            .enforcing_state(&selected)
            .await
            .is_err()
    );
    let state = f
        .reader()
        .expect_tenant_identity(f.setup_key)
        .enforcing_state(&selected)
        .await
        .unwrap();
    assert_eq!(
        state.principals.get("service").unwrap().principal_kind,
        PrincipalKind::ServicePrincipal
    );
}

#[tokio::test]
async fn disable_after_preparation_stops_activation_until_the_same_bootstrap_can_resume() {
    let f = Fixture::new().await;
    let (prepared, release) = f.data.arm(BOOTSTRAP_RECEIPT_PATH, false);
    let input = spec();
    let mut preparing = Box::pin(f.run(&input, false));
    tokio::select! {
        result = prepared => result.unwrap(),
        outcome = &mut preparing => panic!("bootstrap ended before its receipt: {outcome:?}"),
    }
    let receipt = f.receipt().await;
    assert_eq!(receipt.phase, Phase::Prepared);
    let reader = IdentityReader::open(&f.root().await).await.unwrap();
    assert!(
        fresh_cut(&reader)
            .await
            .unwrap()
            .registered(NAME, f.operation)
            .await
            .unwrap()
    );
    f.change(IdentityCommand::Disable {
        id: "service".into(),
    })
    .await;
    release.send(()).unwrap();
    assert!(preparing.await.is_err());
    assert_eq!(f.receipt().await.phase, Phase::EventsCommitted);
    let publisher = f.owner().open_indexed_catalog().await.unwrap();
    assert!(Box::pin(publisher.publish_permissions()).await.is_err());
    assert!(f.run(&input, true).await.is_err());
    f.change(IdentityCommand::AdvanceDisable {
        id: "service".into(),
        revision: fresh_cut(&reader).await.unwrap().revision(),
    })
    .await;
    f.change(IdentityCommand::Enable {
        id: "service".into(),
    })
    .await;
    assert_eq!(f.run(&input, true).await.unwrap().receipt_id, receipt.id);
    assert_eq!(f.receipt().await.phase, Phase::Committed);
    Box::pin(publisher.publish_permissions()).await.unwrap();
}

#[tokio::test]
async fn registration_refuses_a_wrong_allocation_or_ineligible_administrator() {
    let f = Fixture::new().await;
    let root = f.root().await;
    let reader = IdentityReader::open(&root).await.unwrap();
    let mut input = spec();
    assert!(
        Box::pin(f.ledger.bootstrap_indexed_metastore(
            &input,
            "operator",
            false,
            f.registry.clone(),
            BUCKET,
            Uuid::new_v4()
        ))
        .await
        .is_err()
    );
    input.binding = Some(IdentityBinding::new("issuer", "email"));
    assert!(f.run(&input, false).await.is_err());
    f.change(IdentityCommand::Onboard {
        id: "task".into(),
        kind: PrincipalKind::Workload,
        subject: "job".into(),
    })
    .await;
    input = spec();
    input.principal = "task".into();
    assert!(f.run(&input, false).await.is_err());
    assert!(
        !fresh_cut(&reader)
            .await
            .unwrap()
            .registered(NAME, f.operation)
            .await
            .unwrap()
    );
    assert!(
        f.ledger
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await
            .unwrap()
            .is_none()
    );
    input = spec();
    input.probe_principals.push("task".into());
    f.run(&input, false).await.unwrap();
    let head = f.ledger.latest_watermark().await.unwrap().unwrap();
    let state = f
        .reader()
        .expect_tenant_identity(f.setup_key)
        .enforcing_state(&head)
        .await
        .unwrap();
    assert_eq!(
        state.principals.get("task").unwrap().principal_kind,
        PrincipalKind::Workload
    );
}

#[tokio::test]
async fn legacy_bootstrap_cannot_be_rebound_by_switching_on_the_indexed_flag() {
    let f = Fixture::new().await;
    f.unbound().await.unwrap();
    let before = f.receipt().await;
    assert_eq!(before.version, 1);
    assert!(f.run(&spec(), true).await.is_err());
    assert_eq!(f.receipt().await, before);
    let head = f.ledger.latest_watermark().await.unwrap().unwrap();
    assert!(
        f.reader()
            .expect_tenant_identity(f.setup_key)
            .enforcing_state(&head)
            .await
            .is_err()
    );
    let reader = IdentityReader::open(&f.root().await).await.unwrap();
    assert!(
        !fresh_cut(&reader)
            .await
            .unwrap()
            .registered(NAME, f.operation)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn preexisting_registration_and_lost_receipt_reply_do_not_repeat_identity_mutations() {
    let f = Fixture::new().await;
    f.change(IdentityCommand::RegisterMetastore {
        id: NAME.into(),
        operation_id: f.operation,
    })
    .await;
    let reader = IdentityReader::open(&f.root().await).await.unwrap();
    let before = fresh_cut(&reader).await.unwrap();
    assert!(before.registered(NAME, f.operation).await.unwrap());
    // A restart without the flag cannot mint a v1 receipt over an
    // in-progress registration. A missing registry does not prove absence.
    assert!(f.unbound().await.is_err());
    assert!(
        Box::pin(f.ledger.bootstrap_metastore(&spec(), "operator", false))
            .await
            .is_err()
    );
    assert!(
        f.ledger
            .read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)
            .await
            .unwrap()
            .is_none()
    );
    f.data.lose(BOOTSTRAP_RECEIPT_PATH, true);
    let initial = f.run(&spec(), false).await.unwrap();
    let recovered = f.run(&spec(), true).await.unwrap();
    assert_eq!(initial, recovered);
    assert_eq!(
        f.receipt().await.indexed_identity.unwrap().revision,
        before.revision()
    );
    assert_eq!(
        fresh_cut(&reader).await.unwrap().revision(),
        before.revision()
    );
}

#[tokio::test]
async fn a_registration_before_the_first_receipt_must_not_be_skipped_by_disable() {
    let f = Fixture::new().await;
    f.change(IdentityCommand::RegisterMetastore {
        id: NAME.into(),
        operation_id: f.operation,
    })
    .await;
    f.change(IdentityCommand::Disable {
        id: "service".into(),
    })
    .await;
    let reader = IdentityReader::open(&f.root().await).await.unwrap();
    let cut = fresh_cut(&reader).await.unwrap();
    let request = IdentityRequest {
        tenant: TENANT.into(),
        operator: "operator".into(),
        issuer: "issuer".into(),
        claim: "sub".into(),
        key: Uuid::now_v7(),
        command: IdentityCommand::AdvanceDisable {
            id: "service".into(),
            revision: cut.revision(),
        },
    };
    let advance = || {
        Box::pin(execute(
            f.registry.clone(),
            f.data.clone(),
            BUCKET,
            &request,
        ))
    };
    assert!(advance().await.is_err());
    assert!(f.run(&spec(), false).await.is_err());
    assert_eq!(fresh_cut(&reader).await.unwrap().revision(), cut.revision());

    // With no receipt and no events the initial bootstrap can still name
    // another eligible principal. It must reuse the original registration.
    let alternate = BootstrapSpec {
        principal: "operator-admin".into(),
        ..spec()
    };
    assert!(f.run(&alternate, true).await.is_err());
    f.run(&alternate, false).await.unwrap();
    let publisher = f.owner().open_indexed_catalog().await.unwrap();
    Box::pin(publisher.publish_permissions()).await.unwrap();
    assert_eq!(fresh_cut(&reader).await.unwrap().revision(), cut.revision());
    let completed = advance().await.unwrap();
    assert!(!completed.pending);
    assert_eq!(completed.revision, cut.revision() + 1);
}
