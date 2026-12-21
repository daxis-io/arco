use super::*;
use crate::authz::migration::revoke::{
    LineageRevokePlan, plan_lineage_revoke, verify_lineage_revoke,
};
use crate::authz::securable::SecurableRef;
use crate::metastore::events::ExternalLocationRecord;

async fn catalog(tables: Vec<TableRecord>) -> Fixture {
    let mut fixture = Fixture::default();
    let manifest = fixture.legacy(1, OLD, tables, false).await;
    fixture.stamps.insert(
        format!("{}/{manifest}", fixture.writer().scope().prefix()),
        OLD,
    );
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
}

async fn reuse_name(fixture: &mut Fixture, at_ms: i64) {
    let manifest = fixture
        .legacy(2, at_ms, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.stamps.insert(
        format!("{}/{manifest}", fixture.writer().scope().prefix()),
        at_ms,
    );
}

async fn revoke(fixture: &Fixture, frozen: &MigrationPlan) -> Result<LineageRevokePlan> {
    revoke_on(fixture, frozen, &SecurableRef::table(X), Privilege::Select).await
}

async fn revoke_on(
    fixture: &Fixture,
    frozen: &MigrationPlan,
    target: &SecurableRef,
    privilege: Privilege,
) -> Result<LineageRevokePlan> {
    let (storage, backend) = fixture.reader(None);
    let result = plan_lineage_revoke(
        &storage,
        CatalogAuthorityKind::Legacy,
        frozen,
        target,
        "p",
        privilege,
    )
    .await;
    backend.assert_read_only();
    result
}

async fn verify(
    fixture: &Fixture,
    frozen: &MigrationPlan,
    expected: &LineageRevokePlan,
) -> Result<LineageRevokePlan> {
    let (storage, backend) = fixture.reader(None);
    let result = verify_lineage_revoke(
        &storage,
        CatalogAuthorityKind::Legacy,
        frozen,
        &SecurableRef::table(X),
        "p",
        Privilege::Select,
        &expected.binding,
    )
    .await;
    backend.assert_read_only();
    result
}

fn assert_reconciliation(error: &CatalogError, detail: &str) {
    assert!(
        matches!(error, CatalogError::PreconditionFailed { message }
            if message.starts_with("lineage revoke requires reconciliation:") && message.contains(detail)),
        "{error}"
    );
}

#[tokio::test]
async fn evidence_binding_is_stable_and_covers_exact_ordered_rows() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let mut legacy = grant("a-legacy", "c.s.name", Type::Table, "select", ADMISSION);
    legacy.properties = BTreeMap::from([
        ("\u{e000}".into(), "one".into()),
        ("𐀀".into(), "two".into()),
    ]);
    let mut typed = grant("z-typed", X, Type::Table, "SELECT", ADMISSION);
    typed.lifecycle_state = LifecycleState::Disabled;
    fixture.grant("typed", typed.clone(), ADMISSION).await;
    fixture.grant("legacy", legacy.clone(), ADMISSION).await;
    let frozen = fixture.report(options()).await;
    let planned = revoke(&fixture, &frozen).await.unwrap();
    assert_eq!(planned.grant_ids, ["a-legacy", "z-typed"]);
    assert_eq!(revoke(&fixture, &frozen).await.unwrap(), planned);
    assert_eq!(verify(&fixture, &frozen, &planned).await.unwrap(), planned);

    assert_eq!(planned.predecessor, frozen.plan.pre_state.metastore_head);
    assert_eq!(
        planned.binding,
        canonical::plan_hash(&json!({
            "domain": "adr-045-lineage-revoke/v1",
            "scope": frozen.plan.scope,
            "authority": "legacy",
            "frozen_plan_id": frozen.plan_id,
            "target": {"object_type": Type::Table.as_str(), "object_id": X},
            "principal_id": "p",
            "privilege": "SELECT",
            "pre_state": frozen.plan.pre_state,
            "selected_rows": [legacy, typed],
        }))
        .unwrap()
    );
}

#[tokio::test]
async fn evidence_binding_refuses_catalog_only_and_ledger_drift() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let source = grant("typed", X, Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source, ADMISSION).await;
    let frozen = fixture.report(options()).await;
    let original = revoke(&fixture, &frozen).await.unwrap();
    assert_eq!(original.grant_ids, ["typed"]);

    let manifest = fixture
        .legacy(2, RENAME, vec![table(X, "name"), table(Y, "other")], false)
        .await;
    fixture.stamps.insert(
        format!("{}/{manifest}", fixture.writer().scope().prefix()),
        RENAME,
    );
    let catalog_moved = revoke(&fixture, &frozen).await.unwrap();
    assert_eq!(original.predecessor, catalog_moved.predecessor);
    assert_eq!(original.grant_ids, catalog_moved.grant_ids);
    assert_reconciliation(
        &verify(&fixture, &frozen, &original).await.unwrap_err(),
        "revoke evidence binding differs",
    );

    fixture
        .principal("unrelated", PrincipalKind::User, false)
        .await;
    let ledger_moved = revoke(&fixture, &frozen).await.unwrap();
    assert_ne!(catalog_moved.predecessor, ledger_moved.predecessor);
    assert_eq!(catalog_moved.grant_ids, ledger_moved.grant_ids);
    assert_reconciliation(
        &verify(&fixture, &frozen, &catalog_moved).await.unwrap_err(),
        "revoke evidence binding differs",
    );
}

#[tokio::test]
async fn evidence_binding_refuses_replaced_or_altered_frozen_plan() {
    let fixture = catalog(vec![table(X, "name")]).await;
    let frozen = fixture.report(options()).await;
    let original = revoke(&fixture, &frozen).await.unwrap();
    let mut other = fixture
        .report(PlanOptions {
            clock_skew_ms: None,
            ..options()
        })
        .await;
    assert_ne!(other.plan_id, frozen.plan_id);
    let replanned = revoke(&fixture, &other).await.unwrap();
    assert_eq!(original.predecessor, replanned.predecessor);
    assert_eq!(original.grant_ids, replanned.grant_ids);
    assert_reconciliation(
        &verify(&fixture, &other, &original).await.unwrap_err(),
        "revoke evidence binding differs",
    );

    other.plan_id = frozen.plan_id;
    assert_reconciliation(
        &verify(&fixture, &other, &original).await.unwrap_err(),
        "frozen plan digest mismatch",
    );
}

#[tokio::test]
async fn evidence_binding_separates_scope_authority_and_requested_tuple() {
    let fixture = Fixture::default();
    let (storage, backend) = fixture.reader(None);
    let other_storage = ScopedStorage::new(backend.clone(), "acme", "other").unwrap();
    let legacy = CatalogAuthorityKind::Legacy;
    let control = CatalogAuthorityKind::ControlV1;
    let select = Privilege::Select;
    let cases = [
        (&storage, legacy, Type::Table, X, "p", select),
        (&other_storage, legacy, Type::Table, X, "p", select),
        (&storage, control, Type::Table, X, "p", select),
        (&storage, legacy, Type::Table, Y, "p", select),
        (&storage, legacy, Type::Schema, X, "p", select),
        (&storage, legacy, Type::Table, X, "q", select),
        (&storage, legacy, Type::Table, X, "p", Privilege::Manage),
    ];
    let mut bindings = BTreeSet::new();
    for (storage, authority, kind, id, principal, privilege) in cases {
        let frozen = plan(
            storage.clone(),
            PlanOptions {
                authority,
                ..options()
            },
        )
        .await
        .unwrap();
        let planned = plan_lineage_revoke(
            storage,
            authority,
            &frozen,
            &SecurableRef::new(kind, id),
            principal,
            privilege,
        )
        .await
        .unwrap();
        assert!(planned.predecessor.is_none());
        assert!(planned.grant_ids.is_empty());
        assert!(bindings.insert(planned.binding));
    }
    backend.assert_read_only();
}

#[tokio::test]
async fn plans_before_stage_and_converges_through_partial_revoke() {
    let mut fixture = catalog(vec![table(X, "name"), table(Y, "other")]).await;
    let mut source = grant("legacy", "c.s.name", Type::Table, "select", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    let mut sibling = grant(
        "second-legacy",
        "c.s.name",
        Type::Table,
        "SELECT",
        ADMISSION,
    );
    fixture
        .grant("admit-sibling", sibling.clone(), ADMISSION)
        .await;
    let unrelated = grant(
        "unrelated-name",
        "c.s.other",
        Type::Table,
        "SELECT",
        ADMISSION,
    );
    fixture.grant("admit-other", unrelated, ADMISSION).await;
    let frozen = fixture.report(options()).await;
    assert_eq!(frozen.plan.history_derived_mappings.len(), 3);
    assert_eq!(
        revoke(&fixture, &frozen).await.unwrap().grant_ids,
        ["legacy", "second-legacy"]
    );
    reuse_name(&mut fixture, RENAME).await;

    let mut staged = grant("a-stage", X, Type::Table, "SELECT", RENAME);
    staged.lifecycle_state = LifecycleState::Disabled;
    fixture.grant("stage", staged.clone(), RENAME).await;
    let mut direct = grant("z-direct", X, Type::Table, "select", RENAME);
    direct.object_type = "table".into();
    fixture.grant("direct", direct.clone(), RENAME).await;
    for (event, row) in [
        (
            "different-id",
            grant("u-id", Y, Type::Table, "SELECT", RENAME),
        ),
        (
            "different-kind",
            grant("u-kind", X, Type::Schema, "SELECT", RENAME),
        ),
        (
            "different-privilege",
            grant("u-priv", X, Type::Table, "MANAGE", RENAME),
        ),
        (
            "different-principal",
            GrantRecord {
                principal_id: "other-principal".into(),
                ..grant("u-principal", X, Type::Table, "SELECT", RENAME)
            },
        ),
    ] {
        fixture.grant(event, row, RENAME).await;
    }
    let both = revoke(&fixture, &frozen).await.unwrap();
    assert_eq!(
        both.grant_ids,
        ["a-stage", "legacy", "second-legacy", "z-direct"]
    );

    source.lifecycle_state = LifecycleState::Deleted;
    fixture.grant("revoke-legacy", source, REUSE).await;
    staged.lifecycle_state = LifecycleState::Deleted;
    fixture.grant("revoke-stage", staged, REUSE).await;
    let suffix = revoke(&fixture, &frozen).await.unwrap();
    assert_eq!(suffix.grant_ids, ["second-legacy", "z-direct"]);
    assert_ne!(both.predecessor, suffix.predecessor);
    assert_eq!(revoke(&fixture, &frozen).await.unwrap(), suffix);

    sibling.lifecycle_state = LifecycleState::Deleted;
    fixture.grant("revoke-sibling", sibling, REUSE).await;
    direct.lifecycle_state = LifecycleState::Deleted;
    fixture.grant("revoke-direct", direct, REUSE).await;
    assert!(
        revoke(&fixture, &frozen)
            .await
            .unwrap()
            .grant_ids
            .is_empty()
    );

    // A separate explicit grant has its own ID and survives the old tombstones.
    let explicit = grant("explicit", X, Type::Table, "SELECT", REUSE + 1);
    fixture.grant("explicit-regrant", explicit, REUSE + 1).await;
    let fresh = fixture.report(options()).await;
    assert_eq!(
        revoke(&fixture, &fresh).await.unwrap().grant_ids,
        ["explicit"]
    );
}

#[tokio::test]
async fn an_old_predecessor_cannot_admit_a_stage_after_revoke() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let source = grant("legacy", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    let frozen = fixture.report(options()).await;
    let report = serde_json::to_value(&frozen).unwrap();
    let (storage, backend) = fixture.reader(None);
    preflight(storage, options(), &report).await.unwrap();
    backend.assert_read_only();
    let predecessor = revoke(&fixture, &frozen).await.unwrap().predecessor;

    let removed = GrantRecord {
        lifecycle_state: LifecycleState::Deleted,
        ..source.clone()
    };
    fixture.grant("revoke", removed, RENAME).await;
    let result = revoke(&fixture, &frozen).await.unwrap();
    assert!(result.grant_ids.is_empty());
    assert_ne!(result.predecessor, predecessor);
    let (storage, backend) = fixture.reader(None);
    assert!(matches!(
        preflight(storage, options(), &report).await,
        Err(CatalogError::CasFailed { .. })
    ));
    backend.assert_read_only();

    // Reusing the ID and the exact row still creates a new effective admission.
    fixture.grant("readmit", source, REUSE).await;
    let error = revoke(&fixture, &frozen).await.unwrap_err();
    assert_reconciliation(&error, "grant legacy: frozen source incarnation differs");
    let fresh = fixture.report(options()).await;
    assert_eq!(
        fresh.plan.history_derived_mappings[0]
            .pre_state
            .admission_event_id
            .as_deref(),
        Some("readmit")
    );
    assert_eq!(
        revoke(&fixture, &fresh).await.unwrap().grant_ids,
        ["legacy"]
    );
}

#[tokio::test]
async fn historical_stage_effect_survives_as_evidence_after_both_rows_are_revoked() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let mut source = grant("legacy", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    let frozen = fixture.report(options()).await;
    let mut staged = grant("typed", X, Type::Table, "SELECT", RENAME);
    staged.lifecycle_state = LifecycleState::Disabled;
    fixture.grant("stage", staged.clone(), RENAME).await;
    let historical_stage = fixture
        .writer()
        .get_raw("ledger/metastore/stage.json")
        .await
        .unwrap();
    for (event, row) in [("revoke-name", &mut source), ("revoke-typed", &mut staged)] {
        row.lifecycle_state = LifecycleState::Deleted;
        fixture.grant(event, row.clone(), REUSE).await;
    }
    let (storage, backend) = fixture.reader(None);
    assert_eq!(
        storage
            .get_raw("ledger/metastore/stage.json")
            .await
            .unwrap(),
        historical_stage
    );
    assert!(matches!(
        preflight(storage, options(), &serde_json::to_value(&frozen).unwrap()).await,
        Err(CatalogError::CasFailed { .. })
    ));
    backend.assert_read_only();
    assert!(
        revoke(&fixture, &frozen)
            .await
            .unwrap()
            .grant_ids
            .is_empty()
    );
}

#[tokio::test]
async fn refuses_unproven_and_ambiguous_names_even_with_an_exact_typed_row() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let source = grant("legacy", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    fixture
        .grant(
            "direct",
            grant("typed", X, Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let no_proof = fixture
        .report(PlanOptions {
            clock_skew_ms: None,
            ..options()
        })
        .await;
    assert_reconciliation(
        &revoke(&fixture, &no_proof).await.unwrap_err(),
        "grant legacy: legacy source mapping is unproven",
    );
    let approved = fixture
        .report(PlanOptions {
            approvals: Some(approval(&source, "admit", X, "ws")),
            ..options()
        })
        .await;
    assert_eq!(
        revoke(&fixture, &approved).await.unwrap().grant_ids,
        ["legacy", "typed"]
    );

    let mut ambiguous = catalog(vec![table(X, "name"), table(Y, "name")]).await;
    ambiguous.grant("admit", source, ADMISSION).await;
    let frozen = ambiguous.report(options()).await;
    assert!(finding(
        &frozen,
        "ambiguous_historical_name",
        Some("legacy")
    ));
    assert_reconciliation(
        &revoke(&ambiguous, &frozen).await.unwrap_err(),
        "grant legacy: legacy source mapping is unproven",
    );
}

#[tokio::test]
async fn refuses_mismatched_or_incomplete_frozen_prefix() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let source = grant("legacy", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    let frozen = fixture.report(options()).await;
    let mut other = catalog(vec![table(X, "name")]).await;
    other.grant("admit", source, ADMISSION + 1).await;
    assert_reconciliation(
        &revoke(&other, &frozen).await.unwrap_err(),
        "frozen predecessor differs",
    );

    fixture
        .writer()
        .delete("ledger/metastore/create-p.json")
        .await
        .unwrap();
    assert_reconciliation(
        &revoke(&fixture, &frozen).await.unwrap_err(),
        "metastore history is incomplete",
    );
}

#[tokio::test]
async fn reconciles_when_the_current_history_no_longer_proves_the_frozen_target() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let source = grant("legacy", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source, ADMISSION).await;
    let frozen = fixture.report(options()).await;
    let expected = revoke(&fixture, &frozen).await.unwrap();
    assert_eq!(expected.grant_ids, ["legacy"]);

    reuse_name(&mut fixture, ADMISSION).await;
    for result in [
        revoke(&fixture, &frozen).await,
        verify(&fixture, &frozen, &expected).await,
    ] {
        assert_reconciliation(
            &result.unwrap_err(),
            "frozen target mapping no longer proven",
        );
    }
}

#[tokio::test]
async fn uuid_shaped_opaque_row_blocks_revoke_until_its_lineage_is_proven() {
    const OPAQUE: &str = "01952b8d-0000-7000-8000-000000000014";
    let mut fixture = catalog(vec![table(X, "name"), table(Y, "other")]).await;
    for (id, target) in [("typed", X), ("different-live-id", Y)] {
        fixture
            .grant(
                id,
                grant(id, target, Type::Table, "SELECT", ADMISSION),
                ADMISSION,
            )
            .await;
    }
    let frozen = fixture.report(options()).await;
    assert_eq!(
        revoke(&fixture, &frozen).await.unwrap().grant_ids,
        ["typed"]
    );

    fixture
        .grant(
            "opaque",
            grant("opaque", OPAQUE, Type::Table, "SELECT", RENAME),
            RENAME,
        )
        .await;
    let with_opaque = fixture.report(options()).await;
    assert!(finding(
        &with_opaque,
        "active_target_missing_or_opaque_name",
        Some("opaque")
    ));
    for report in [&frozen, &with_opaque] {
        assert_reconciliation(
            &revoke(&fixture, report).await.unwrap_err(),
            "grant opaque: legacy source mapping is unproven",
        );
    }

    // Creating a live object with those bytes does not settle this admission's opaque target.
    fixture
        .legacy(
            2,
            REUSE,
            vec![table(X, "name"), table(Y, "other"), table(OPAQUE, "new")],
            false,
        )
        .await;
    let refreshed = fixture.report(options()).await;
    assert!(finding(
        &refreshed,
        "direct_id_admission_unproven",
        Some("opaque")
    ));
    assert_eq!(
        refreshed
            .plan
            .direct_immutable_id_grants
            .iter()
            .map(|grant| grant.pre_state.legacy_grant.grant_id.as_str())
            .collect::<Vec<_>>(),
        ["different-live-id", "typed"]
    );
    for report in [&with_opaque, &refreshed] {
        assert_reconciliation(
            &revoke(&fixture, report).await.unwrap_err(),
            "grant opaque: legacy source mapping is unproven",
        );
    }
}

#[tokio::test]
async fn historical_uuid_alias_blocks_both_direct_selection_and_exclusion() {
    let mut fixture = Fixture::default();
    let catalog_record = |id: &str, name: &str| CatalogRecord {
        id: id.into(),
        name: name.into(),
        description: None,
        created_at: OLD,
        updated_at: OLD,
        properties_json: None,
        storage_root: None,
        owner_principal_id: None,
    };
    let mut state = CatalogState {
        catalogs: vec![catalog_record(CAT, X), catalog_record(X, "other")],
        ..CatalogState::empty()
    };
    let manifest = fixture.legacy_state(1, OLD, &state).await;
    fixture.stamps.insert(
        format!("{}/{manifest}", fixture.writer().scope().prefix()),
        OLD,
    );
    fixture.principal("p", PrincipalKind::User, true).await;
    let mut source = grant("alias", X, Type::Catalog, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;

    state.catalogs[0].name = "renamed".into();
    let manifest = fixture.legacy_state(2, RENAME, &state).await;
    fixture.stamps.insert(
        format!("{}/{manifest}", fixture.writer().scope().prefix()),
        RENAME,
    );
    let frozen = fixture.report(options()).await;
    assert!(frozen.plan.direct_immutable_id_grants.is_empty());
    assert!(finding(
        &frozen,
        "direct_id_admission_unproven",
        Some("alias")
    ));
    assert_eq!(
        frozen.plan.unresolved_grants[0]
            .admission_event_id
            .as_deref(),
        Some("admit")
    );
    for target in [CAT, X] {
        assert_reconciliation(
            &revoke_on(
                &fixture,
                &frozen,
                &SecurableRef::catalog(target),
                Privilege::Select,
            )
            .await
            .unwrap_err(),
            "grant alias: legacy source mapping is unproven",
        );
    }

    // Disabling the old row after the rename does not replace its ambiguous admission.
    source.lifecycle_state = LifecycleState::Disabled;
    source.updated_at_ms = REUSE;
    fixture.grant("disable", source.clone(), REUSE).await;
    let disabled = fixture.report(options()).await;
    assert_reconciliation(
        &revoke_on(
            &fixture,
            &disabled,
            &SecurableRef::catalog(X),
            Privilege::Select,
        )
        .await
        .unwrap_err(),
        "grant alias: legacy source mapping is unproven",
    );

    // A new admission after the alias disappears can prove the same bytes name the ID.
    source.lifecycle_state = LifecycleState::Active;
    fixture.grant("readmit", source, REUSE + 1).await;
    let active = fixture.report(options()).await;
    let [direct] = active.plan.direct_immutable_id_grants.as_slice() else {
        panic!("the readmitted grant should have direct evidence");
    };
    assert_eq!(
        direct.pre_state.admission_event_id.as_deref(),
        Some("readmit")
    );
    for (target, expected) in [(CAT, Vec::new()), (X, vec!["alias"])] {
        assert_eq!(
            revoke_on(
                &fixture,
                &active,
                &SecurableRef::catalog(target),
                Privilege::Select
            )
            .await
            .unwrap()
            .grant_ids,
            expected,
        );
    }
}

#[tokio::test]
async fn direct_rows_need_retained_admission_evidence_and_live_modeled_targets() {
    let mut fixture = catalog(vec![table(X, "name"), table(Y, "other")]).await;
    fixture
        .grant(
            "direct",
            grant("direct", Y, Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let proven = fixture.report(options()).await;
    assert_eq!(proven.plan.direct_immutable_id_grants.len(), 1);
    assert!(
        revoke(&fixture, &proven)
            .await
            .unwrap()
            .grant_ids
            .is_empty()
    );
    let untimed = fixture
        .report(PlanOptions {
            clock_skew_ms: None,
            ..options()
        })
        .await;
    assert!(untimed.plan.direct_immutable_id_grants.is_empty());
    assert!(finding(
        &untimed,
        "direct_id_admission_unproven",
        Some("direct")
    ));
    assert_reconciliation(
        &revoke(&fixture, &untimed).await.unwrap_err(),
        "grant direct: legacy source mapping is unproven",
    );

    fixture
        .legacy(2, RENAME, vec![table(X, "name")], false)
        .await;
    assert_reconciliation(
        &revoke(&fixture, &proven).await.unwrap_err(),
        "grant direct: legacy source mapping is unproven",
    );

    fixture
        .grant(
            "unmodeled",
            grant("unmodeled", X, Type::View, "SELECT", REUSE),
            REUSE,
        )
        .await;
    let frozen = fixture.report(options()).await;
    assert_reconciliation(
        &revoke_on(
            &fixture,
            &frozen,
            &SecurableRef::new(Type::View, X),
            Privilege::Select,
        )
        .await
        .unwrap_err(),
        "grant unmodeled: legacy source mapping is unproven",
    );
}

async fn external_location(fixture: &mut Fixture, id: &str, name: &str, landed: i64) {
    fixture
        .event(
            name,
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: id.into(),
                name: name.into(),
                url: format!("s3://fixture-bucket/{name}"),
                credential_id: "fixture-credential".into(),
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: OLD,
                properties: BTreeMap::new(),
            }),
            landed,
        )
        .await;
}

#[tokio::test]
async fn external_location_revoke_requires_evidence_for_opaque_rows() {
    let mut fixture = catalog(Vec::new()).await;
    for (id, name) in [(X, "warehouse"), (Y, "other")] {
        external_location(&mut fixture, id, name, OLD).await;
        fixture
            .grant(
                id,
                grant(id, id, Type::ExternalLocation, "READ FILES", ADMISSION),
                ADMISSION,
            )
            .await;
    }
    let target = SecurableRef::new(Type::ExternalLocation, X);
    let frozen = fixture
        .report(PlanOptions {
            clock_skew_ms: None,
            ..options()
        })
        .await;
    assert_eq!(frozen.plan.direct_immutable_id_grants.len(), 2);
    assert_eq!(
        revoke_on(&fixture, &frozen, &target, Privilege::ReadFiles)
            .await
            .unwrap()
            .grant_ids,
        [X]
    );

    fixture
        .grant(
            "opaque",
            grant(
                "opaque",
                "warehouse",
                Type::ExternalLocation,
                "READ_FILES",
                RENAME,
            ),
            RENAME,
        )
        .await;
    let frozen = fixture.report(options()).await;
    assert!(finding(
        &frozen,
        "active_target_missing_or_opaque_name",
        Some("opaque")
    ));
    assert_reconciliation(
        &revoke_on(&fixture, &frozen, &target, Privilege::ReadFiles)
            .await
            .unwrap_err(),
        "grant opaque: legacy source mapping is unproven",
    );
}

#[tokio::test]
async fn external_location_created_after_admission_cannot_prove_a_direct_row() {
    let mut fixture = catalog(Vec::new()).await;
    external_location(&mut fixture, Y, "original", OLD).await;
    fixture
        .grant(
            "late-address",
            grant(
                "late-address",
                X,
                Type::ExternalLocation,
                "READ_FILES",
                ADMISSION,
            ),
            ADMISSION,
        )
        .await;
    // The payload predates the grant, but the location's event follows it in the ledger.
    external_location(&mut fixture, X, "late", RENAME).await;
    let frozen = fixture.report(options()).await;
    assert!(frozen.plan.direct_immutable_id_grants.is_empty());
    assert!(finding(
        &frozen,
        "direct_id_admission_unproven",
        Some("late-address")
    ));
    for target in [X, Y] {
        assert_reconciliation(
            &revoke_on(
                &fixture,
                &frozen,
                &SecurableRef::new(Type::ExternalLocation, target),
                Privilege::ReadFiles,
            )
            .await
            .unwrap_err(),
            "grant late-address: legacy source mapping is unproven",
        );
    }
}

#[tokio::test]
async fn frozen_approval_cannot_redirect_canonical_uuid_at_any_liveness() {
    let mut fixture = catalog(vec![table(Y, "approved")]).await;
    let source = grant("opaque", X, Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    let frozen = fixture
        .report(PlanOptions {
            approvals: Some(approval(&source, "admit", Y, "ws")),
            ..options()
        })
        .await;
    assert_eq!(frozen.plan.operator_approved_mappings.len(), 1);

    for revision in [
        None,
        Some((2, RENAME, vec![table(X, "created"), table(Y, "approved")])),
        Some((3, REUSE, vec![table(Y, "approved")])),
    ] {
        if let Some((sequence, at_ms, tables)) = revision {
            fixture.legacy(sequence, at_ms, tables, false).await;
        }
        for target in [X, Y] {
            assert_reconciliation(
                &revoke_on(
                    &fixture,
                    &frozen,
                    &SecurableRef::table(target),
                    Privilege::Select,
                )
                .await
                .unwrap_err(),
                "grant opaque: frozen operator approval redirects a canonical UUID or live ID",
            );
        }
    }
}

#[tokio::test]
async fn stale_mapping_can_exclude_a_source_only_while_disjointness_is_proven() {
    let mut fixture = catalog(vec![table(X, "name"), table(Y, "other")]).await;
    let mut source = grant("legacy", "c.s.other", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    fixture
        .grant(
            "typed",
            grant("typed", X, Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let historical = fixture.report(options()).await;
    let approved = fixture
        .report(PlanOptions {
            approvals: Some(approval(&source, "admit", Y, "ws")),
            ..options()
        })
        .await;

    source.owner = "new-owner".into();
    fixture.grant("metadata-only", source.clone(), RENAME).await;
    assert_eq!(
        revoke(&fixture, &historical).await.unwrap().grant_ids,
        ["typed"]
    );
    for (report, target) in [(&historical, Y), (&approved, X)] {
        assert_reconciliation(
            &revoke_on(
                &fixture,
                report,
                &SecurableRef::table(target),
                Privilege::Select,
            )
            .await
            .unwrap_err(),
            "grant legacy: frozen source incarnation differs",
        );
    }

    source.object_id = "c.s.name".into();
    fixture
        .grant("move-to-plausible-name", source.clone(), REUSE)
        .await;
    assert_reconciliation(
        &revoke(&fixture, &historical).await.unwrap_err(),
        "grant legacy: frozen source incarnation differs",
    );

    source.object_id = Y.into();
    fixture
        .grant("move-to-different-live-id", source, REUSE + 1)
        .await;
    assert_eq!(
        revoke(&fixture, &historical).await.unwrap().grant_ids,
        ["typed"]
    );
}

#[tokio::test]
async fn disabled_typed_rows_are_selected_but_disabled_legacy_rows_need_admission_proof() {
    let mut fixture = catalog(vec![table(X, "name")]).await;
    let typed = GrantRecord {
        lifecycle_state: LifecycleState::Disabled,
        ..grant("typed", X, Type::Table, "SELECT", ADMISSION)
    };
    fixture.grant("typed-disabled", typed, ADMISSION).await;
    let mut source = grant("legacy", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", source.clone(), ADMISSION).await;
    let active = fixture.report(options()).await;
    assert_eq!(
        revoke(&fixture, &active).await.unwrap().grant_ids,
        ["legacy", "typed"]
    );

    source.lifecycle_state = LifecycleState::Disabled;
    fixture.grant("legacy-disabled", source, RENAME).await;
    assert_reconciliation(
        &revoke(&fixture, &active).await.unwrap_err(),
        "grant legacy: frozen source incarnation differs",
    );
    let disabled = fixture.report(options()).await;
    assert_reconciliation(
        &revoke(&fixture, &disabled).await.unwrap_err(),
        "grant legacy: legacy source mapping is unproven",
    );
}
