use super::*;
use crate::authz::migration::revoke::{LineageRevokePlan, plan_lineage_revoke};
use crate::authz::securable::SecurableRef;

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
    let (storage, backend) = fixture.reader(None);
    let result = plan_lineage_revoke(
        &storage,
        CatalogAuthorityKind::Legacy,
        frozen,
        &SecurableRef::table(X),
        "p",
        Privilege::Select,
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
    assert_eq!(
        revoke(&fixture, &frozen).await.unwrap().grant_ids,
        ["legacy"]
    );

    reuse_name(&mut fixture, ADMISSION).await;
    assert_reconciliation(
        &revoke(&fixture, &frozen).await.unwrap_err(),
        "frozen target mapping no longer proven",
    );
}
