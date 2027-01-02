//! Exercise the two independent HEADs through the mounted JWT routes. A
//! credential value is deliberately different from its tenant principal ID.

use super::*;
use arco_catalog::identity::commands::{
    IdentityCommand, IdentityOutcome, IdentityRequest, execute,
};

#[path = "tenant_identity/disable.rs"]
mod disable;
#[path = "tenant_identity/groups.rs"]
mod groups;
#[path = "tenant_identity/queue.rs"]
mod queue;
#[path = "tenant_identity/recovery.rs"]
mod recovery;

async fn publication(
    store: &Metastore,
) -> (
    arco_catalog::catalog_authority::IndexedCatalog,
    arco_uc::MetastorePermissionSource,
) {
    Box::pin(publication::open(
        store.registry.clone(),
        store.data.clone(),
        BUCKET,
        store.operation_id,
    ))
    .await
}

const SUBJECT: &str = "external-login";
const TENANT_ADMIN: &str = "tenant-admin";
const BUCKET: &str = "s3://catalog";

impl Metastore {
    async fn change_identity(&self, command: IdentityCommand) -> IdentityOutcome {
        let request = IdentityRequest {
            tenant: TENANT.into(),
            operator: "operator".into(),
            issuer: ISSUER.into(),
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
    }

    async fn setup_tenant(&self) {
        self.change_identity(IdentityCommand::Setup {
            id: TENANT_ADMIN.into(),
            kind: PrincipalKind::User,
            subject: "tenant-login".into(),
        })
        .await;
        self.change_identity(IdentityCommand::Onboard {
            id: ADMIN.into(),
            kind: PrincipalKind::User,
            subject: SUBJECT.into(),
        })
        .await;
    }

    async fn registered(second_admin: bool) -> Self {
        let store = Self::provisioned().await;
        mark(&store.indexed).await;
        activate(&store.data).await;
        store.setup_tenant().await;
        let spec = BootstrapSpec {
            principal: ADMIN.into(),
            break_glass: if second_admin {
                vec![TENANT_ADMIN.into()]
            } else {
                vec![]
            },
            probe_principals: vec![],
            starter_grants: vec![],
            identity_cut: None,
            binding: Some(IdentityBinding::new(ISSUER, "sub")),
        };
        // Bootstrap registers the exact allocation as identity revision 3.
        Box::pin(store.ledger.bootstrap_indexed_metastore(
            &spec,
            "operator",
            false,
            store.registry.clone(),
            BUCKET,
            store.operation_id,
        ))
        .await
        .unwrap();
        store.publish().await.unwrap();
        store
    }

    fn tenant_config(&self) -> Config {
        Config {
            indexed_tenant_identity: true,
            ..self.config()
        }
    }

    async fn tenant_server(&self) -> Router {
        Box::pin(self.open(self.tenant_config()))
            .await
            .unwrap()
            .test_router()
    }

    async fn disable(&self) -> u64 {
        let outcome = self
            .change_identity(IdentityCommand::Disable { id: ADMIN.into() })
            .await;
        assert!(outcome.pending);
        outcome.revision
    }

    async fn enable(&self, revision: u64) {
        let progress = self
            .change_identity(IdentityCommand::AdvanceDisable {
                id: ADMIN.into(),
                revision,
            })
            .await;
        assert!(!progress.pending);
        self.change_identity(IdentityCommand::Enable { id: ADMIN.into() })
            .await;
    }

    fn assert_read_only(&self) {
        let (data, registry) = self.take_calls();
        assert_eq!(data.put + registry.put + data.list + registry.list, 0);
    }

    fn assert_warm_calls(
        &self,
        operation: &str,
        requests: u32,
        max_depth: u32,
        writes: u32,
    ) -> String {
        let (data, registry) = self.take_calls();
        let depth = self.data.steps.take();
        let count = data.total() + registry.total();
        assert!(
            count <= requests && depth <= max_depth,
            "{operation}: {count}/{depth} exceeds {requests}/{max_depth}"
        );
        // Compared with the unbound pilot, add one registry lookup, one
        // claim and two HEAD reads. The binding checks can run concurrently.
        assert_eq!(
            data,
            Counts {
                get_with_meta: 7 + writes,
                head: 3,
                put: writes,
                ..Counts::default()
            }
        );
        assert_eq!(
            registry,
            Counts {
                get_with_meta: 2 + writes,
                ..Counts::default()
            }
        );
        // Admission and disclosure have independent freshness barriers.
        assert_eq!(self.data.identity_heads.swap(0, Ordering::Relaxed), 2);
        format!("tenant warm {operation}: {count} calls in {depth} steps, {data:?} {registry:?}")
    }
}

#[tokio::test]
async fn warm_create_get_and_replay_use_the_stable_id_and_two_fresh_identity_pins() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    assert_eq!(
        create(&server, SUBJECT, "warm", "warm").await.status,
        StatusCode::CREATED
    );
    assert_eq!(get(&server, SUBJECT, "warm").await.status, StatusCode::OK);

    store.take_calls();
    store.data.steps.take();
    store.data.identity_heads.store(0, Ordering::Relaxed);
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    println!("{}", store.assert_warm_calls("create", 15, 6, 1));
    let read = get(&server, SUBJECT, "sales").await;
    assert_eq!(read.status, StatusCode::OK);
    assert_eq!(read.raw, created.raw);
    println!("{}", store.assert_warm_calls("get", 12, 4, 0));
    assert_eq!(create(&server, SUBJECT, "k1", "sales").await, created);
    println!("{}", store.assert_warm_calls("replay", 12, 5, 0));

    let cells = store.cells().await;
    let id = created.body["id"].as_str().unwrap();
    assert_eq!(cells[&format!("guard/1/{id}")]["owner"], ADMIN);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
    for row in audit {
        assert_eq!(row["principal"], ADMIN);
        assert_eq!(row["identity"], "3");
    }
    assert!(!serde_json::to_string(&cells).unwrap().contains(SUBJECT));

    // A signed token with the stable ID itself has no subject reservation.
    store.take_calls();
    assert_eq!(
        create(&server, ADMIN, "k1", "sales").await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get(&server, ADMIN, "sales").await.status,
        StatusCode::NOT_FOUND
    );
    store.assert_read_only();
}

#[tokio::test]
async fn a_lost_answer_replays_after_restart_but_never_after_disable() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    store.data.arm(Fault::LostAnswer);
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    let head = store.head_version().await;
    let cold = store.tenant_server().await;
    assert_eq!(create(&cold, SUBJECT, "k1", "sales").await, created);

    store.disable().await;
    let restarted = store.tenant_server().await;
    store.take_calls();
    for router in [&server, &cold, &restarted] {
        let replay = create(router, SUBJECT, "k1", "sales").await;
        assert_eq!(replay.status, StatusCode::FORBIDDEN);
        assert_eq!(create(router, SUBJECT, "k2", "sales").await, replay);
        assert_eq!(create(router, SUBJECT, "k3", "new").await, replay);
        let hidden = get(router, SUBJECT, "sales").await;
        assert_eq!(hidden.status, StatusCode::NOT_FOUND);
        // Equal-length names keep Content-Length comparable, too.
        assert_eq!(
            hidden.without("sales"),
            get(router, SUBJECT, "other").await.without("other")
        );
    }
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

#[tokio::test]
async fn a_disable_after_commit_withholds_both_success_and_lost_answer_proof() {
    let faults: [fn(Pause) -> Fault; 2] = [Fault::DelayedAnswer, Fault::LostAnswerPauseProof];
    for fault in faults {
        let store = Metastore::registered(true).await;
        let server = store.tenant_server().await;
        let (arrived, resume) = store.data.arm_paused(fault);
        store.data.identity_heads.store(0, Ordering::Relaxed);
        let request = create(&server, SUBJECT, "k1", "sales");
        tokio::pin!(request);
        tokio::select! {
            reached = arrived => reached.unwrap(),
            answer = &mut request => panic!("skipped response barrier: {answer:?}"),
        }
        assert_eq!(store.data.identity_heads.swap(0, Ordering::Relaxed), 1);
        let head = store.head_version().await;
        let revision = store.disable().await;
        store.take_calls();
        store.data.identity_heads.store(0, Ordering::Relaxed);
        resume.send(()).unwrap();
        let unknown = request.await;
        assert_eq!(store.data.identity_heads.swap(0, Ordering::Relaxed), 1);
        assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
        assert!(unknown.retry_after);
        assert_eq!(
            create(&server, SUBJECT, "k1", "sales").await.status,
            StatusCode::FORBIDDEN
        );
        store.assert_read_only();

        assert_eq!(store.head_version().await, head);
        // Completion consumes the pre-disable catalog version. An enable
        // permits replay but cannot change the original admission evidence.
        store.enable(revision).await;
        assert_ne!(store.head_version().await, head);
        let fenced = store.head_version().await;
        store.take_calls();
        let replay = create(&server, SUBJECT, "k1", "sales").await;
        assert_eq!(replay.status, StatusCode::CREATED, "{}", replay.body);
        assert!(!unknown.raw.contains(replay.body["id"].as_str().unwrap()));
        assert_eq!(get(&server, SUBJECT, "sales").await.raw, replay.raw);
        store.assert_read_only();
        assert_eq!(store.head_version().await, fenced);
        let (audit, receipts) = store.selected().await;
        assert_eq!((audit.len(), receipts), (1, 1));
        assert_eq!(audit[0]["identity"], "3");
    }
}

#[tokio::test]
async fn an_unrelated_identity_advance_during_recovery_preserves_the_committed_answer() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let (arrived, resume) = store.data.arm_paused(Fault::LostAnswerPauseProof);
    let request = create(&server, SUBJECT, "k1", "sales");
    tokio::pin!(request);
    tokio::select! {
        reached = arrived => reached.unwrap(),
        answer = &mut request => panic!("skipped recovery pin: {answer:?}"),
    }
    let head = store.head_version().await;
    let advance = store
        .change_identity(IdentityCommand::Onboard {
            id: "colleague".into(),
            subject: "other-login".into(),
            kind: PrincipalKind::User,
        })
        .await;
    assert_eq!(advance.revision, 4);
    store.take_calls();
    store.data.identity_heads.store(0, Ordering::Relaxed);
    resume.send(()).unwrap();
    let created = request.await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    assert_eq!(store.data.identity_heads.swap(0, Ordering::Relaxed), 1);
    assert_eq!(create(&server, SUBJECT, "k1", "sales").await, created);
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
    assert_eq!(audit[0]["identity"], "3");
}

#[tokio::test]
async fn a_catalog_conflict_cannot_reuse_admission_after_disable() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let (arrived, resume) = store.data.arm_paused(Fault::Delay);
    let request = create(&server, SUBJECT, "k1", "sales");
    tokio::pin!(request);
    tokio::select! {
        reached = arrived => reached.unwrap(),
        answer = &mut request => panic!("skipped conditional write: {answer:?}"),
    }
    // Disablement alone does not conflict with the in-flight metastore
    // CAS. A separate metastore commit forces fresh admission on retry.
    store.disable().await;
    let other = store.tenant_server().await;
    let winner = create(&other, "tenant-login", "k2", "other").await;
    assert_eq!(winner.status, StatusCode::CREATED, "{}", winner.body);
    let head = store.head_version().await;
    store.take_calls();
    resume.send(()).unwrap();
    let refused = request.await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.body);
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
    assert_eq!(audit[0]["principal"], TENANT_ADMIN);
    assert_eq!(audit[0]["identity"], "4");
}

#[tokio::test]
async fn a_disable_after_the_first_identity_snapshot_hides_get_and_replay() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let mut head = store.head_version().await;
    for (replay, status) in [
        (false, StatusCode::NOT_FOUND),
        (true, StatusCode::FORBIDDEN),
    ] {
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        *store.data.after_identity_head.lock().unwrap() = Some(Pause { arrived, release });
        let request = async {
            if replay {
                create(&server, SUBJECT, "k1", "sales").await
            } else {
                get(&server, SUBJECT, "sales").await
            }
        };
        tokio::pin!(request);
        tokio::select! {
            reached = reached => reached.unwrap(),
            answer = &mut request => panic!("skipped identity admission: {answer:?}"),
        }
        let revision = store.disable().await;
        store.take_calls();
        resume.send(()).unwrap();
        let denied = request.await;
        assert_eq!(denied.status, status, "{}", denied.body);
        assert!(!denied.raw.contains(created.body["id"].as_str().unwrap()));
        store.assert_read_only();
        assert_eq!(store.head_version().await, head);
        store.enable(revision).await;
        assert_ne!(store.head_version().await, head);
        head = store.head_version().await;
    }
}

#[tokio::test]
async fn disabling_the_last_metastore_admin_closes_the_scope_until_enable() {
    let store = Metastore::registered(false).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let revision = store.disable().await;
    store.take_calls();
    assert!(Box::pin(store.open(store.tenant_config())).await.is_err());
    for answer in [
        create(&server, SUBJECT, "k1", "sales").await,
        create(&server, SUBJECT, "k2", "new").await,
        get(&server, SUBJECT, "sales").await,
    ] {
        assert_eq!(
            answer.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{}",
            answer.body
        );
        assert_eq!(answer.body["code"], "scope_not_ready");
        assert!(answer.retry_after);
    }
    store.assert_read_only();
    store.enable(revision).await;
    assert_eq!(create(&server, SUBJECT, "k1", "sales").await, created);
    assert_eq!(
        get(&store.tenant_server().await, SUBJECT, "sales")
            .await
            .raw,
        created.raw
    );
}

#[tokio::test]
async fn serving_requires_the_exact_tenant_setup_bootstrap_and_credential_configuration() {
    let legacy = Metastore::ready().await;
    assert!(Box::pin(legacy.open(legacy.tenant_config())).await.is_err());
    legacy.setup_tenant().await;
    let registration = IdentityRequest {
        tenant: TENANT.into(),
        operator: "operator".into(),
        issuer: ISSUER.into(),
        claim: "sub".into(),
        key: Uuid::now_v7(),
        command: IdentityCommand::RegisterMetastore {
            id: WORKSPACE.into(),
            operation_id: legacy.operation_id,
        },
    };
    // Registration must refuse a legacy receipt before it can leave a
    // permanent entry that no future disable can fence.
    assert!(
        Box::pin(execute(
            legacy.registry.clone(),
            legacy.data.clone(),
            BUCKET,
            &registration
        ))
        .await
        .is_err()
    );
    assert!(Box::pin(legacy.open(legacy.tenant_config())).await.is_err());

    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let mut issuer = store.tenant_config();
    issuer.jwt.issuer = Some("https://other.example".into());
    let mut claim = store.tenant_config();
    claim.jwt.user_claim = "login".into();
    store.take_calls();
    for config in [issuer, claim] {
        assert!(Box::pin(store.open(config)).await.is_err());
    }

    // Turning off tenant mode must never interpret a raw claim as ADMIN.
    if let Ok(unbound) = Box::pin(store.open(store.config())).await {
        let router = unbound.test_router();
        let hidden = get(&router, ADMIN, "sales").await;
        assert_eq!(hidden.status, StatusCode::NOT_FOUND);
        assert!(!hidden.raw.contains(created.body["id"].as_str().unwrap()));
        let denied = create(&router, ADMIN, "k1", "sales").await;
        assert_eq!(denied.status, StatusCode::FORBIDDEN);
        assert_eq!(create(&router, ADMIN, "k2", "new").await, denied);
    }
    store.assert_read_only();
}

#[tokio::test]
async fn warm_serving_rechecks_both_halves_of_the_tenant_allocation() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    for (backend, key) in [
        (&store.registry, ALLOCATION_RECORD),
        (&store.data, IDENTITY_CLAIM),
    ] {
        let path = format!("tenant={TENANT}/identity/{key}");
        let original = backend.inner.get(&path).await.unwrap();
        backend.inner.delete(&path).await.unwrap();
        store.take_calls();
        assert!(Box::pin(store.open(store.tenant_config())).await.is_err());
        for answer in [
            get(&server, SUBJECT, "sales").await,
            create(&server, SUBJECT, "k1", "sales").await,
            create(&server, SUBJECT, "k2", "new").await,
        ] {
            assert!(answer.status.is_server_error(), "{}", answer.body);
            assert!(!answer.raw.contains(created.body["id"].as_str().unwrap()));
        }
        store.assert_read_only();
        backend
            .inner
            .put(&path, original, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert_eq!(get(&server, SUBJECT, "sales").await.raw, created.raw);
    }
}

#[tokio::test]
async fn a_warm_server_rejects_rollback_of_an_observed_disablement() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let path = format!("tenant={TENANT}/identity{HEAD}");
    let enabled = store.data.inner.get(&path).await.unwrap();
    store.disable().await;
    assert_eq!(
        get(&server, SUBJECT, "sales").await.status,
        StatusCode::NOT_FOUND
    );

    // Restoring the bytes of a formerly valid HEAD must not revive this
    // caller on a server that has already witnessed a later revision.
    store
        .data
        .inner
        .put(&path, enabled, WritePrecondition::None)
        .await
        .unwrap();
    store.take_calls();
    for answer in [
        get(&server, SUBJECT, "sales").await,
        create(&server, SUBJECT, "k1", "sales").await,
        create(&server, SUBJECT, "k2", "new").await,
    ] {
        assert_eq!(
            answer.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{}",
            answer.body
        );
        assert_eq!(answer.body["code"], "scope_not_ready");
        assert!(!answer.raw.contains(created.body["id"].as_str().unwrap()));
    }
    store.assert_read_only();
}

/// The schema writer is a library entry point. Bind it to the same tenant
/// and permission source that authorize the parent on the mounted routes.
#[tokio::test]
async fn a_bound_schema_resolves_the_owner_and_rechecks_identity_on_replay() {
    use arco_catalog::authz::enforce::CatalogCaller;
    use arco_catalog::storage_allocation::TenantIdentityProvisioner;
    use arco_catalog::{CatalogError, WriteOptions};
    use arco_uc::MetastorePermissionSource;
    use arco_uc::permissions::{CompiledPermissionSource, RequestMarker};

    let store = Metastore::registered(true).await;
    let parent = create(&store.tenant_server().await, SUBJECT, "parent", "sales").await;
    assert_eq!(parent.status, StatusCode::CREATED);
    let root = TenantIdentityProvisioner::open_ready(
        store.registry.clone(),
        store.data.clone(),
        TENANT,
        BUCKET,
    )
    .await
    .unwrap();
    let source =
        &MetastorePermissionSource::for_tenant_identity(store.data.clone(), root.operation_id());
    let owner = || {
        let provisioner = CatalogStorageProvisioner::new_indexed_metastore(
            store.registry.clone(),
            store.data.clone(),
            &scope(),
            BUCKET,
            store.operation_id,
        )
        .unwrap();
        provisioner
            .observe_indexed_permissions(source.position_recorder(&scope()).unwrap())
            .unwrap();
        provisioner
    };
    let binding = IdentityBinding::new(ISSUER, "sub");
    let catalog = owner().open_indexed_catalog().await.unwrap();
    let catalog =
        Box::pin(
            catalog.with_tenant_identity(root, binding.clone(), |scope, pin| async move {
                source
                    .enforcing_for_request(&scope, &pin, &RequestMarker::default())
                    .await
            }),
        )
        .await
        .unwrap();
    let writer = &owner()
        .open_indexed_schema_writer()
        .await
        .unwrap()
        .with_tenant_identity(&catalog)
        .unwrap();
    let schema = |subject: &str, label: &str, name: &'static str| {
        let caller = CatalogCaller::new(subject, scope(), Some(binding.clone()));
        let opts = WriteOptions::with_idempotency(key(label)).with_caller(caller);
        async move {
            let marker = &RequestMarker::default();
            writer
                .create_schema_pinned("sales", name, None, opts, |scope, pin| async move {
                    source.enforcing_for_request(&scope, &pin, marker).await
                })
                .await
        }
    };

    let created = schema(SUBJECT, "s1", "raw").await.unwrap();
    let body: Value = serde_json::from_str(created.response.get()).unwrap();
    let id = body["id"].as_str().unwrap();
    let cells = store.cells().await;
    assert_eq!(cells[&format!("guard/2/{id}")]["owner"], ADMIN);
    let audit = &cells[&format!("audit/{:020}/00", created.revision.revision())];
    assert_eq!(audit["principal"], ADMIN);
    assert_eq!(audit["identity"], "3");

    let head = store.head_version().await;
    store.take_calls();
    let replay = schema(SUBJECT, "s1", "raw").await.unwrap();
    assert_eq!(replay.response.get(), created.response.get());
    assert_eq!(replay.revision, created.revision);
    assert!(matches!(
        schema(ADMIN, "s1", "raw").await,
        Err(CatalogError::RequestFailed {
            http_status: 403,
            ..
        })
    ));
    store.assert_read_only();

    store.disable().await;
    store.take_calls();
    for (label, name) in [("s1", "raw"), ("s2", "new")] {
        assert!(matches!(
            schema(SUBJECT, label, name).await,
            Err(CatalogError::RequestFailed {
                http_status: 403,
                ..
            })
        ));
    }
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
}

#[tokio::test]
async fn concurrent_warm_requests_share_only_fresh_admission_checks() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    for replay in [false, true] {
        store.take_calls();
        store.data.identity_heads.store(0, Ordering::Relaxed);
        // Poll the eight arrivals together on one runtime turn. Independent
        // catalog pins and the per-request workspace marker are still required.
        let answers = futures::future::join_all((0..8).map(|_| async {
            if replay {
                create(&server, SUBJECT, "k1", "sales").await
            } else {
                get(&server, SUBJECT, "sales").await
            }
        }))
        .await;
        for answer in answers {
            assert_eq!(answer.raw, created.raw);
            assert_eq!(
                answer.status,
                if replay {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                }
            );
        }
        let (data, registry) = store.take_calls();
        let heads = store.data.identity_heads.swap(0, Ordering::Relaxed);
        let total = data.total() + registry.total();
        println!(
            "tenant burst replay={replay}: {total} calls, {heads} identity observations, {data:?} {registry:?}"
        );
        assert_eq!(
            registry,
            Counts {
                get_with_meta: 2,
                ..Counts::default()
            }
        );
        assert!((2..=16).contains(&heads));
        assert_eq!(
            data,
            Counts {
                get_with_meta: 2 + 8 * 3 + heads,
                head: if replay { 8 * 3 } else { 3 },
                ..Counts::default()
            }
        );
    }
}

#[tokio::test]
async fn later_requests_never_share_an_in_flight_binding_snapshot() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    for (backend, key) in [
        (&store.registry, ALLOCATION_RECORD),
        (&store.data, IDENTITY_CLAIM),
    ] {
        let path = format!("tenant={TENANT}/identity/{key}");
        let original = backend.inner.get(&path).await.unwrap();
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        *backend.after_identity_binding.lock().unwrap() = Some(Pause { arrived, release });
        let early = get(&server, SUBJECT, "sales");
        tokio::pin!(early);
        tokio::select! {
            reached = reached => reached.unwrap(),
            answer = &mut early => panic!("missed allocation read: {answer:?}"),
        }
        backend.inner.delete(&path).await.unwrap();
        store.take_calls();
        let denied = tokio::time::timeout(
            Duration::from_secs(3),
            futures::future::join_all((0..4).map(|_| get(&server, SUBJECT, "sales"))),
        )
        .await
        .expect("new arrivals must not wait on an older batch");
        for answer in denied {
            assert!(answer.status.is_server_error(), "{}", answer.body);
            assert!(!answer.raw.contains(created.body["id"].as_str().unwrap()));
        }
        let (data, registry) = store.take_calls();
        assert_eq!(registry.get_with_meta, 2);
        assert_eq!(data.put + registry.put, 0);
        resume.send(()).unwrap();
        let _ = early.await;
        backend
            .inner
            .put(&path, original, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert_eq!(get(&server, SUBJECT, "sales").await.raw, created.raw);
    }
}

#[tokio::test]
async fn failed_refresh_fences_an_admission_still_loading_permissions() {
    let store = Metastore::registered(true).await;
    let server = store.tenant_server().await;
    let created = create(&server, SUBJECT, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let version = store.head_version().await;
    let (marker, finish_marker) = store.data.pause_after_pin();
    let (arrived, identity) = oneshot::channel();
    let (finish_identity, release) = oneshot::channel();
    *store.data.after_identity_head.lock().unwrap() = Some(Pause { arrived, release });
    let mut earlier = Box::pin(create(&server, SUBJECT, "k2", "new"));
    tokio::select! {
        pair = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::try_join!(marker, identity)
        }) => { pair.unwrap().unwrap(); }
        answer = &mut earlier => panic!("missed concurrent permission and identity reads: {answer:?}"),
    }
    finish_identity.send(()).unwrap();
    // The identity capture is inline. Its refresh lock must be released even
    // though the independent permission read is still paused.
    assert!(futures::poll!(&mut earlier).is_pending());
    let path = format!("tenant={TENANT}/identity{HEAD}");
    let saved = store.data.inner.get(&path).await.unwrap();
    store.data.inner.delete(&path).await.unwrap();
    store.take_calls();
    let failed = get(&server, SUBJECT, "sales").await;
    assert_eq!(failed.status, StatusCode::SERVICE_UNAVAILABLE);
    store
        .data
        .inner
        .put(&path, saved, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    finish_marker.send(()).unwrap();
    assert_eq!(earlier.await.status, StatusCode::SERVICE_UNAVAILABLE);
    store.assert_read_only();
    assert_eq!(store.head_version().await, version);
    assert_eq!(get(&server, SUBJECT, "sales").await.raw, created.raw);
}
