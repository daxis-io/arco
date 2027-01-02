//! Barriers on the actual metastore HEADs, including process loss between
//! the metastore publication and the tenant cursor CAS.
use super::*;

pub(super) fn advance(revision: u64) -> IdentityRequest {
    IdentityRequest {
        tenant: TENANT.into(),
        operator: "operator".into(),
        issuer: ISSUER.into(),
        claim: "sub".into(),
        key: Uuid::now_v7(),
        command: IdentityCommand::AdvanceDisable {
            id: ADMIN.into(),
            revision,
        },
    }
}

async fn submit(
    store: &Metastore,
    input: &IdentityRequest,
) -> arco_catalog::Result<IdentityOutcome> {
    Box::pin(execute(
        store.registry.clone(),
        store.data.clone(),
        BUCKET,
        input,
    ))
    .await
}

async fn register_before_receipt(store: &Metastore, name: &str) {
    let operation_id = Uuid::new_v4();
    let scope = ControlPlaneScope::workspace_alias(TENANT, name).unwrap();
    CatalogStorageProvisioner::new_indexed_metastore(
        store.registry.clone(),
        store.data.clone(),
        &scope,
        BUCKET,
        operation_id,
    )
    .unwrap()
    .provision()
    .await
    .unwrap();
    store
        .change_identity(IdentityCommand::RegisterMetastore {
            id: name.into(),
            operation_id,
        })
        .await;
}

async fn add_second(store: &Metastore, name: &str) {
    let scope = ControlPlaneScope::workspace_alias(TENANT, name).unwrap();
    let operation = Uuid::new_v4();
    let provisioner = CatalogStorageProvisioner::new_indexed_metastore(
        store.registry.clone(),
        store.data.clone(),
        &scope,
        BUCKET,
        operation,
    )
    .unwrap();
    provisioner.provision().await.unwrap();
    mark(&ScopedStorage::new_metastore_scoped(store.data.clone(), &scope).unwrap()).await;
    let workspace = ScopedStorage::new(store.data.clone(), TENANT, name).unwrap();
    activate_ledger_protocol(
        &workspace,
        LedgerDrainAttestation {
            attested_by: "operator".into(),
            deployment_id: "deployment-1".into(),
            statement: "new root without writers".into(),
            attested_at_ms: 1,
        },
    )
    .await
    .unwrap();
    mark(&workspace).await;
    let ledger = MetastoreLedger::new(workspace)
        .unwrap()
        .published_by_caller();
    let spec = BootstrapSpec {
        principal: ADMIN.into(),
        break_glass: vec![TENANT_ADMIN.into()],
        probe_principals: vec![],
        starter_grants: vec![],
        identity_cut: None,
        binding: Some(IdentityBinding::new(ISSUER, "sub")),
    };
    Box::pin(ledger.bootstrap_indexed_metastore(
        &spec,
        "operator",
        false,
        store.registry.clone(),
        BUCKET,
        operation,
    ))
    .await
    .unwrap();
    let catalog = provisioner.open_indexed_catalog().await.unwrap();
    Box::pin(catalog.publish_permissions()).await.unwrap();
}

#[tokio::test]
async fn original_membership_prefix_cursor_and_historical_step_receipts() {
    let store = Metastore::registered(true).await;
    let second = format!("{WORKSPACE}-2");
    Box::pin(add_second(&store, &second)).await;
    let path = format!("tenant={TENANT}/metastore={second}{HEAD}");
    let before = store.data.inner.get(&path).await.unwrap();
    let first = store.head_version().await;
    let revision = store.disable().await;
    // This registration has no bootstrap receipt. Reading latest membership instead
    // of the disable revision would make completion impossible.
    register_before_receipt(&store, "zzz").await;
    let step = advance(revision);
    store.data.arm(Fault::LostAnswer);
    let result = submit(&store, &step).await.unwrap();
    assert!(result.pending);
    let barrier = store.head_version().await;
    assert_ne!(first, barrier);
    let replay = submit(&store, &step).await.unwrap();
    assert!(replay.pending && replay.replayed);
    assert_eq!(replay.revision, result.revision);
    assert_eq!(store.data.inner.get(&path).await.unwrap(), before);
    let mut enable = advance(revision);
    enable.command = IdentityCommand::Enable { id: ADMIN.into() };
    assert!(submit(&store, &enable).await.is_err());
    let last = advance(revision);
    let end = submit(&store, &last).await.unwrap();
    assert!(!end.pending);
    assert_ne!(store.data.inner.get(&path).await.unwrap(), before);
    assert_eq!(store.head_version().await, barrier);
    submit(&store, &enable).await.unwrap();
    assert_eq!(submit(&store, &step).await.unwrap(), replay);
    let done = submit(&store, &last).await.unwrap();
    assert!(done.replayed && !done.pending);
    assert!(submit(&store, &advance(revision)).await.is_err());
}

#[tokio::test]
async fn crash_between_barrier_and_cursor_resumes_without_another_metastore_write() {
    let store = Metastore::registered(true).await;
    let initial = store.head_version().await;
    let revision = store.disable().await;
    let step = advance(revision);
    let (reached, _resume) = store.data.arm_paused(Fault::DelayedAnswer);
    let mut worker = Box::pin(submit(&store, &step));
    tokio::select! {
        reached = reached => reached.unwrap(),
        answer = &mut worker => panic!("missed metastore publication: {answer:?}"),
    }
    drop(worker);
    let barrier = store.head_version().await;
    assert_ne!(barrier, initial);
    // Lose the tenant answer as well. Both copies must select the one receipt.
    store.data.arm(Fault::LostAnswer);
    let (one, two) = tokio::join!(submit(&store, &step), submit(&store, &step));
    let one = one.unwrap();
    let two = two.unwrap();
    assert!(!one.pending && !two.pending);
    assert_eq!(one.revision, two.revision);
    assert_eq!(one.revision, revision + 1);
    assert!(submit(&store, &step).await.unwrap().replayed);
    assert_eq!(store.head_version().await, barrier);
}

#[tokio::test]
async fn missing_receipt_or_wrong_disable_proof_cannot_release_an_enable() {
    let store = Metastore::registered(true).await;
    register_before_receipt(&store, "aaa").await;
    let revision = store.disable().await;
    let before = store.head_version().await;
    let mut wrong = advance(revision);
    wrong.issuer = "https://wrong.example".into();
    assert!(submit(&store, &wrong).await.is_err());
    assert!(submit(&store, &advance(revision - 1)).await.is_err());
    for _ in 0..2 {
        assert!(submit(&store, &advance(revision)).await.is_err());
    }
    let mut enable = advance(revision);
    enable.command = IdentityCommand::Enable { id: ADMIN.into() };
    assert!(submit(&store, &enable).await.is_err());
    assert_eq!(store.head_version().await, before);
}

#[tokio::test]
async fn completion_consumes_a_delayed_writers_compare_and_swap() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let (reached, resume) = store.data.arm_paused(Fault::Delay);
    let mut write = Box::pin(create(&server, SUBJECT, "old", "sales"));
    tokio::select! {
        reached = reached => reached.unwrap(),
        answer = &mut write => panic!("missed catalog CAS: {answer:?}"),
    }
    let revision = store.disable().await;
    let completed = submit(&store, &advance(revision)).await.unwrap();
    assert!(!completed.pending);
    let head = store.head_version().await;
    resume.send(()).unwrap();
    assert_eq!(write.await.status, StatusCode::FORBIDDEN);
    assert_eq!(store.head_version().await, head);
    let (audit, receipts) = store.selected().await;
    assert!(audit.is_empty());
    assert_eq!(receipts, 0);
}
