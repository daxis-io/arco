use super::*;
#[cfg(feature = "test-utils")]
use crate::state_store::principal_authority::IdentityMutation;

async fn check(
    fixture: &Fixture,
    storage: ScopedStorage,
    backend: &ReadOnly,
    options: PlanOptions,
    report: &Value,
) -> Result<()> {
    let inventory = |objects: Vec<ObjectMeta>| {
        objects
            .into_iter()
            .map(|meta| (meta.path, meta.version))
            .collect::<BTreeMap<_, _>>()
    };
    let before = inventory(fixture.backend.list("").await.unwrap());
    let result = preflight(storage, options, report).await;
    backend.assert_read_only();
    // Includes reservations, intents, watermarks and both marker objects.
    assert_eq!(before, inventory(fixture.backend.list("").await.unwrap()));
    result.map(|_| ())
}

fn rehash(report: &mut Value) {
    report["plan_id"] = json!(canonical::plan_hash(&report["plan"]).unwrap());
}

fn assert_pre_state_mismatch(error: &CatalogError) {
    assert!(
        matches!(
            error,
            CatalogError::CasFailed { message }
                if message == "authz migration plan pre-state differs from the selected cut"
        ),
        "{error}"
    );
}

#[tokio::test]
async fn frozen_preflight_accepts_legacy_and_rejects_invalid_reports() {
    let mut fixture = Fixture::default();
    let manifest = fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture.stamps.insert(
        format!("{}/{manifest}", fixture.writer().scope().prefix()),
        OLD,
    );
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
        .grant(
            "admit",
            grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "direct",
            grant("direct", X, Type::Table, "MODIFY", ADMISSION),
            ADMISSION,
        )
        .await;
    let report = serde_json::to_value(fixture.report(options()).await).unwrap();
    let (storage, backend) = fixture.reader(None);
    check(&fixture, storage.clone(), &backend, options(), &report)
        .await
        .unwrap();

    for (path, value, rehash_report, error) in [
        ("/plan/version", json!(1), true, "unsupported"),
        ("/plan_id", json!("wrong"), false, "digest mismatch"),
        (
            "/plan/scope/root/workspaceId",
            json!("other"),
            true,
            "scope mismatch",
        ),
        (
            "/plan/authority",
            json!("control/v1"),
            true,
            "authority mismatch",
        ),
        (
            "/plan/direct_immutable_id_grants/0/admission_event_sha256",
            json!("changed"),
            true,
            "evidence mismatch",
        ),
        (
            "/plan/history_derived_mappings/0/admission_event_sha256",
            json!("changed"),
            true,
            "evidence mismatch",
        ),
    ] {
        let mut edited = report.clone();
        *edited.pointer_mut(path).unwrap() = value;
        if rehash_report {
            rehash(&mut edited);
        }
        let actual = check(&fixture, storage.clone(), &backend, options(), &edited)
            .await
            .unwrap_err();
        assert!(actual.to_string().contains(error), "{path}: {actual}");
    }
}

#[tokio::test]
async fn frozen_preflight_requires_independent_operator_approval() {
    let mut fixture = Fixture::default();
    fixture
        .legacy(1, OLD, vec![table(X, "name"), table(Y, "other")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    let row = grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", row.clone(), ADMISSION).await;
    // Keep the catalog history read identical with and without approval.
    let without_approval = || PlanOptions {
        clock_skew_ms: None,
        ..options()
    };
    let approved = |target| PlanOptions {
        approvals: Some(approval(&row, "admit", target, "ws")),
        ..without_approval()
    };
    let report = serde_json::to_value(fixture.report(approved(X)).await).unwrap();
    let (storage, backend) = fixture.reader(None);
    check(&fixture, storage.clone(), &backend, approved(X), &report)
        .await
        .unwrap();
    let error = check(
        &fixture,
        storage.clone(),
        &backend,
        without_approval(),
        &report,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("evidence mismatch"), "{error}");

    // A self-consistent report for another live object carries its own valid digest.
    let forged = serde_json::to_value(fixture.report(approved(Y)).await).unwrap();
    let error = check(&fixture, storage, &backend, approved(X), &forged)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("evidence mismatch"), "{error}");
}

#[tokio::test]
async fn frozen_preflight_accepts_control_v1_and_rejects_catalog_movement() {
    let fixture = Fixture::default();
    let store =
        ControlCatalogAuthority::new(fixture.writer(), StateScope::new("acme", "ws", "catalog"))
            .unwrap()
            .with_projection_notifier(Arc::new(NoNotify));
    store
        .create_catalog("first", None, WriteOptions::default())
        .await
        .unwrap();
    let control = || PlanOptions {
        authority: CatalogAuthorityKind::ControlV1,
        ..options()
    };
    let report = serde_json::to_value(fixture.report(control()).await).unwrap();
    let (storage, backend) = fixture.reader(None);
    check(&fixture, storage.clone(), &backend, control(), &report)
        .await
        .unwrap();
    store
        .create_catalog("second", None, WriteOptions::default())
        .await
        .unwrap();
    let error = check(&fixture, storage, &backend, control(), &report)
        .await
        .unwrap_err();
    assert_pre_state_mismatch(&error);
}

#[tokio::test]
async fn frozen_preflight_rejects_ledger_movement() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    let report = serde_json::to_value(fixture.report(options()).await).unwrap();
    fixture.principal("p", PrincipalKind::User, false).await;
    let (storage, backend) = fixture.reader(None);
    let error = check(&fixture, storage, &backend, options(), &report)
        .await
        .unwrap_err();
    assert_pre_state_mismatch(&error);
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn frozen_preflight_rejects_identity_movement() {
    let fixture = Fixture::default();
    let scope = ControlPlaneScope::new("acme", "ws", "metastore").unwrap();
    let writer = ScopedStorage::new_metastore_scoped(fixture.backend.clone(), &scope).unwrap();
    write_legacy_genesis(&writer).await;
    let tenant =
        PrincipalIdentityStore::new(IdentityStorage::new(fixture.backend.clone(), "acme").unwrap())
            .unwrap();
    let create = |name: &str| IdentityMutation::Create {
        name: name.into(),
        kind: PrincipalKind::User,
    };
    tenant.commit(create("first"), None).await.unwrap();
    let (_, backend) = fixture.reader(None);
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope).unwrap();
    let report = serde_json::to_value(plan(storage.clone(), options()).await.unwrap()).unwrap();
    check(&fixture, storage.clone(), &backend, options(), &report)
        .await
        .unwrap();
    tenant.commit(create("second"), None).await.unwrap();
    let error = check(&fixture, storage, &backend, options(), &report)
        .await
        .unwrap_err();
    assert_pre_state_mismatch(&error);
}

#[tokio::test]
async fn frozen_preflight_leaves_unsettled_slot_and_markers_untouched() {
    let fixture = Fixture::default();
    let writer = fixture.writer();
    activate_ledger_protocol(&writer, drain()).await.unwrap();
    let report = serde_json::to_value(fixture.report(options()).await).unwrap();
    let slot = "ledger/metastore-sequences/00000000000000000001.event_id";
    writer
        .put_raw(slot, "orphan".into(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let (storage, backend) = fixture.reader(None);
    let error = check(&fixture, storage, &backend, options(), &report)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("requires a settled ledger head"));
    assert_eq!(
        writer.get_raw(slot).await.unwrap(),
        Bytes::from_static(b"orphan")
    );
    for path in [
        MIGRATION_WATERMARK_PATHS[0],
        MIGRATION_WATERMARK_PATHS[1],
        FORMAT_MARKER_PATH,
    ] {
        assert!(writer.head_raw(path).await.unwrap().is_none(), "{path}");
    }
}

#[tokio::test]
async fn frozen_preflight_reads_mixed_history_at_a_version_two_activation() {
    use crate::metastore::ledger::protocol::activate_ledger_protocol_with_legacy_boundary;

    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .principal("legacy", PrincipalKind::User, false)
        .await;
    activate_ledger_protocol_with_legacy_boundary(&fixture.writer(), drain())
        .await
        .unwrap();
    fixture.principal("owned", PrincipalKind::User, false).await;
    let report = serde_json::to_value(fixture.report(options()).await).unwrap();
    let (storage, backend) = fixture.reader(None);
    check(&fixture, storage, &backend, options(), &report)
        .await
        .unwrap();
}
