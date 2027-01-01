#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod durable_checkpoint;
mod frozen_preflight;
mod lineage_revoke;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arco_core::storage::{
    ClassifiedBytes, ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition,
    WriteResult,
};
use arco_core::{CatalogDomain, CatalogPaths, ControlPlaneScope, Error};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::*;
use crate::authz::formats::{FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker};
use crate::catalog_authority::{CatalogProjectionNotifier, ControlCatalogAuthority};
use crate::manifest::{
    CatalogDomainManifest, DomainManifestPointer, compute_manifest_hash, format_manifest_id,
};
use crate::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use crate::parquet_util::{CatalogRecord, NamespaceRecord, TableRecord};
use crate::state::CatalogState;
use crate::state_store::{ProjectionIntentV1, StateScope};
use crate::tier1_snapshot::write_catalog_snapshot_in_dir;
use crate::{CatalogPatch, WriteOptions};

const CAT: &str = "01952b8d-0000-7000-8000-000000000010";
const SCHEMA: &str = "01952b8d-0000-7000-8000-000000000011";
const X: &str = "01952b8d-0000-7000-8000-000000000012";
const Y: &str = "01952b8d-0000-7000-8000-000000000013";
const OLD: i64 = 100_000;
const ADMISSION: i64 = 110_000;
const RENAME: i64 = 120_000;
const REUSE: i64 = 130_000;

#[derive(Default)]
struct Fixture {
    backend: Arc<MemoryBackend>,
    stamps: BTreeMap<String, i64>,
}

impl Fixture {
    fn writer(&self) -> ScopedStorage {
        ScopedStorage::new(self.backend.clone(), "acme", "ws").unwrap()
    }

    fn reader(&self, drift: Option<(String, usize)>) -> (ScopedStorage, Arc<ReadOnly>) {
        let readonly = Arc::new(ReadOnly {
            memory: self.backend.clone(),
            stamps: self.stamps.clone(),
            drift,
            probes: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        });
        (
            ScopedStorage::new(readonly.clone(), "acme", "ws").unwrap(),
            readonly,
        )
    }

    async fn event(&mut self, id: &str, mutation: MetastoreMutation, landed: i64) {
        let storage = self.writer();
        let ledger = MetastoreLedger::new(storage.clone()).unwrap();
        let sequence = ledger
            .inspect_head()
            .await
            .unwrap()
            .watermark
            .map_or(1, |w| w.sequence + 1);
        let scope = ControlPlaneScope::new("acme", "ws", "ws").unwrap();
        let event = MetastoreEvent::new_scoped(&scope, id, sequence, mutation);
        ledger.append_event(&event).await.unwrap();
        self.stamps.insert(
            format!("{}/ledger/metastore/{id}.json", storage.scope().prefix()),
            landed,
        );
    }

    async fn principal(&mut self, id: &str, kind: PrincipalKind, bound: bool) {
        self.event(
            &format!("create-{id}"),
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: id.into(),
                name: id.into(),
                principal_kind: kind,
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: OLD,
                properties: BTreeMap::new(),
            }),
            OLD,
        )
        .await;
        if bound {
            let storage = self.writer();
            if storage
                .head_raw(FORMAT_MARKER_PATH)
                .await
                .unwrap()
                .is_none()
            {
                activate_ledger_protocol(&storage, drain()).await.unwrap();
                let marker = FormatCapabilityMarkerV1::new(
                    storage.scope(),
                    MarkerAttestation {
                        attested_by: "fixture".into(),
                        drain_attestation: "writers drained".into(),
                        attested_at_ms: OLD,
                    },
                )
                .unwrap();
                publish_format_marker(&storage, &marker).await.unwrap();
            }
            self.event(
                &format!("bind-{id}"),
                MetastoreMutation::PrincipalIdentityBound {
                    principal_id: id.into(),
                    binding: binding(),
                },
                OLD,
            )
            .await;
        }
    }

    async fn grant(&mut self, event: &str, row: GrantRecord, landed: i64) {
        self.event(event, MetastoreMutation::GrantUpserted(row), landed)
            .await;
    }

    async fn legacy(
        &self,
        seq: u64,
        at_ms: i64,
        tables: Vec<TableRecord>,
        null_parent: bool,
    ) -> String {
        let state = CatalogState {
            catalogs: vec![CatalogRecord {
                id: CAT.into(),
                name: "c".into(),
                description: None,
                created_at: OLD,
                updated_at: OLD,
                properties_json: None,
                storage_root: None,
                owner_principal_id: None,
            }],
            namespaces: vec![NamespaceRecord {
                id: SCHEMA.into(),
                catalog_id: (!null_parent).then(|| CAT.to_string()),
                name: "s".into(),
                description: None,
                created_at: OLD,
                updated_at: OLD,
                properties_json: None,
                storage_root: None,
                owner_principal_id: None,
            }],
            tables,
            ..CatalogState::empty()
        };
        self.legacy_state(seq, at_ms, &state).await
    }

    async fn legacy_state(&self, seq: u64, at_ms: i64, state: &CatalogState) -> String {
        let storage = self.writer();
        let manifest_id = format_manifest_id(seq);
        let path = CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &manifest_id);
        let pointer_path = history::pointer_path(CatalogAuthorityKind::Legacy);
        if seq == 1 {
            let genesis = CatalogDomainManifest {
                updated_at: DateTime::from_timestamp_millis(at_ms - 1).unwrap(),
                ..CatalogDomainManifest::new()
            };
            let path = CatalogPaths::domain_manifest_snapshot(
                CatalogDomain::Catalog,
                &genesis.manifest_id,
            );
            storage
                .put_raw(
                    &path,
                    serde_json::to_vec(&genesis).unwrap().into(),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
        }
        let id = format_manifest_id(seq - 1);
        let parent_path = CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &id);
        let parent_bytes = storage.get_raw(&parent_path).await.unwrap();
        let snapshot_path = arco_core::storage_keys::StateKey::snapshot_attempt_dir(
            CatalogDomain::Catalog,
            seq,
            "fixture-attempt",
        )
        .to_string();
        let snapshot = write_catalog_snapshot_in_dir(&storage, seq, &snapshot_path, state, None)
            .await
            .unwrap();
        let at = DateTime::from_timestamp_millis(at_ms).unwrap();
        let manifest = CatalogDomainManifest {
            manifest_id: manifest_id.clone(),
            snapshot_version: seq,
            snapshot_path,
            snapshot: Some(snapshot),
            previous_manifest_path: Some(parent_path),
            parent_hash: Some(compute_manifest_hash(&parent_bytes)),
            updated_at: at,
            ..CatalogDomainManifest::new()
        };
        storage
            .put_raw(
                &path,
                serde_json::to_vec(&manifest).unwrap().into(),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        let pointer = DomainManifestPointer {
            manifest_id,
            manifest_path: path.clone(),
            epoch: 0,
            parent_pointer_hash: None,
            updated_at: at,
        };
        storage
            .put_raw(
                &pointer_path,
                serde_json::to_vec(&pointer).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        path
    }

    async fn delete(&self, path: &str) {
        self.backend
            .delete(&format!("{}/{path}", self.writer().scope().prefix()))
            .await
            .unwrap();
    }

    async fn report(&self, options: PlanOptions) -> MigrationPlan {
        let (storage, backend) = self.reader(None);
        let before = self.backend.list("").await.unwrap();
        let plan = plan(storage, options).await.unwrap();
        backend.assert_read_only();
        let after = self.backend.list("").await.unwrap();
        let inventory = |v: Vec<ObjectMeta>| {
            v.into_iter()
                .map(|m| (m.path, m.version))
                .collect::<BTreeMap<_, _>>()
        };
        assert_eq!(inventory(before), inventory(after));
        plan
    }
}

struct ReadOnly {
    memory: Arc<MemoryBackend>,
    stamps: BTreeMap<String, i64>,
    drift: Option<(String, usize)>,
    probes: AtomicUsize,
    writes: AtomicUsize,
}

impl ReadOnly {
    fn stamp(&self, meta: &mut ObjectMeta) {
        if let Some(ms) = self.stamps.get(&meta.path) {
            meta.last_modified = DateTime::from_timestamp_millis(*ms);
        }
    }

    fn assert_read_only(&self) {
        assert_eq!(
            self.writes.load(Ordering::Relaxed),
            0,
            "no PUT or DELETE permitted"
        );
    }

    fn deny_write<T>(&self) -> arco_core::Result<T> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        Err(Error::InvalidInput("read-only migration fixture".into()))
    }
}

#[async_trait]
impl StorageBackend for ReadOnly {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.memory.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.memory.get_range(path, range).await
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> arco_core::Result<ClassifiedBytes> {
        self.memory.get_range_with_ownership(path, range).await
    }

    async fn put(&self, _: &str, _: Bytes, _: WritePrecondition) -> arco_core::Result<WriteResult> {
        self.deny_write()
    }

    async fn delete(&self, _: &str) -> arco_core::Result<()> {
        self.deny_write()
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        let mut objects = self.memory.list(prefix).await?;
        for meta in &mut objects {
            self.stamp(meta);
        }
        Ok(objects)
    }

    async fn list_page(
        &self,
        prefix: &str,
        start: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.memory.list_page(prefix, start, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let mut meta = self.memory.head(path).await?;
        if let Some(meta) = &mut meta {
            self.stamp(meta);
            if self.drift.as_ref().is_some_and(|(target, stable_probes)| {
                target == path && self.probes.fetch_add(1, Ordering::Relaxed) >= *stable_probes
            }) {
                meta.version.push_str("-moved");
            }
        }
        Ok(meta)
    }

    async fn signed_url(&self, _: &str, _: Duration) -> arco_core::Result<String> {
        Err(Error::InvalidInput(
            "no signed URLs in migration fixtures".into(),
        ))
    }
}

fn drain() -> LedgerDrainAttestation {
    LedgerDrainAttestation {
        attested_by: "fixture".into(),
        deployment_id: "fixture".into(),
        statement: "writers drained".into(),
        attested_at_ms: OLD,
    }
}

fn binding() -> IdentityBinding {
    IdentityBinding::new("https://fixture.invalid", "sub")
}

fn options() -> PlanOptions {
    PlanOptions {
        authority: CatalogAuthorityKind::Legacy,
        clock_skew_ms: Some(1_000),
        approvals: None,
        identity_binding: Some(binding()),
    }
}

fn table(id: &str, name: &str) -> TableRecord {
    TableRecord {
        id: id.into(),
        name: name.into(),
        namespace_id: SCHEMA.into(),
        description: None,
        location: None,
        format: None,
        created_at: OLD,
        updated_at: OLD,
        table_type: None,
        properties_json: None,
        owner_principal_id: None,
    }
}

fn grant(id: &str, target: &str, kind: Type, privilege: &str, stamp: i64) -> GrantRecord {
    GrantRecord {
        grant_id: id.into(),
        object_id: target.into(),
        object_type: kind.as_str().into(),
        principal_id: "p".into(),
        privilege: privilege.into(),
        owner: "operator".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: stamp,
        properties: BTreeMap::new(),
        identity_cut: None,
    }
}

fn finding(plan: &MigrationPlan, reason: &str, grant_id: Option<&str>) -> bool {
    plan.plan
        .blockers
        .iter()
        .any(|f| f.reason == reason && f.grant_id.as_deref() == grant_id)
}

fn approval(row: &GrantRecord, event: &str, target: &str, scope: &str) -> ApprovedMappings {
    serde_json::from_value(json!({
        "version": 1,
        "scope": { "tenantId": "acme", "root": { "kind": "workspace", "workspaceId": scope }},
        "mappings": [{
            "grant_id": row.grant_id,
            "legacy_row_sha256": deterministic_hash(row).unwrap(),
            "effective_admission_event_id": event,
            "target_type": row.object_type,
            "target_id": target,
            "approved_by": "fixture-operator"
        }]
    }))
    .unwrap()
}

#[tokio::test]
async fn legacy_name_reuse_reports_x_additions_and_y_removals_with_identical_bytes() {
    let mut fixture = Fixture::default();
    fixture
        .legacy(1, OLD - 1, vec![table(X, "before")], false)
        .await;
    let margin = options().clock_skew_ms.unwrap();
    let landing_at_equality = ADMISSION - 2 * margin;
    let base = fixture
        .legacy(2, landing_at_equality, vec![table(X, "name")], false)
        .await;
    fixture.stamps.insert(
        format!("{}/{base}", fixture.writer().scope().prefix()),
        landing_at_equality,
    );
    fixture
        .legacy(3, RENAME, vec![table(X, "renamed")], false)
        .await;
    fixture
        .legacy(4, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
        .grant(
            "use-c",
            grant("uc", CAT, Type::Catalog, "USE_CATALOG", ADMISSION),
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "use-s",
            grant("us", SCHEMA, Type::Schema, "USE_SCHEMA", ADMISSION),
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "grant-x",
            grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let first = fixture.report(options()).await;
    let second = fixture.report(options()).await;
    let bytes = serde_json::to_vec(&first).unwrap();
    assert_eq!(bytes, serde_json::to_vec(&second).unwrap());
    assert_eq!(first.plan_id, canonical::plan_hash(&first.plan).unwrap());
    let [only] = first.plan.history_derived_mappings.as_slice() else {
        panic!("expected one mapping")
    };
    assert_eq!(
        (
            &*only.target.id,
            only.pre_state.admission_event_id.as_deref().unwrap()
        ),
        (X, "grant-x")
    );
    assert!(only.destination_rows.is_empty());
    let Proof::RetainedCatalogHistory {
        lower_bound_ms,
        revisions,
        ..
    } = &only.proof
    else {
        panic!("expected authenticated chronology");
    };
    // Equality does not stop the walk early. This proof reaches positive genesis.
    assert_eq!(landing_at_equality + margin, *lower_bound_ms);
    assert_eq!(
        revisions
            .iter()
            .map(|revision| revision.id.clone())
            .collect::<Vec<_>>(),
        (0..=4).rev().map(format_manifest_id).collect::<Vec<_>>()
    );
    let doc: Value = serde_json::from_slice(&bytes).unwrap();
    for (direction, target) in [("additions", X), ("removals", Y)] {
        let rows = doc["plan"]["impact"][direction].as_array().unwrap();
        assert!(
            rows.iter()
                .any(|r| r["object"]["object_id"] == target && r["capability"] == "SELECT"),
            "{doc}"
        );
    }
}

#[tokio::test]
async fn reactivation_and_target_changes_replace_admission_but_metadata_upserts_do_not() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .legacy(2, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    let first = grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("first", first.clone(), ADMISSION).await;
    fixture
        .grant(
            "removed",
            GrantRecord {
                lifecycle_state: LifecycleState::Deleted,
                ..first.clone()
            },
            RENAME,
        )
        .await;
    let reactivated = GrantRecord {
        updated_at_ms: REUSE + 3_000,
        ..first.clone()
    };
    fixture
        .grant("reactivated", reactivated.clone(), REUSE + 3_000)
        .await;
    fixture
        .grant(
            "metadata",
            GrantRecord {
                owner: "new-operator".into(),
                updated_at_ms: REUSE,
                ..reactivated
            },
            REUSE,
        )
        .await;
    let report = fixture.report(options()).await;
    let [mapping] = report.plan.history_derived_mappings.as_slice() else {
        panic!("expected reactivated mapping")
    };
    assert_eq!(
        mapping.pre_state.admission_event_id.as_deref(),
        Some("reactivated")
    );
    assert_eq!(mapping.target.id, Y);
    assert_eq!(mapping.pre_state.legacy_grant.owner, "new-operator");

    fixture
        .grant(
            "tuple-change",
            GrantRecord {
                object_id: "c.s.renamed".into(),
                privilege: "MODIFY".into(),
                updated_at_ms: REUSE + 4_000,
                ..first
            },
            REUSE + 4_000,
        )
        .await;
    let report = fixture.report(options()).await;
    let [mapping] = report.plan.history_derived_mappings.as_slice() else {
        panic!("expected new tuple mapping")
    };
    assert_eq!(
        mapping.pre_state.admission_event_id.as_deref(),
        Some("tuple-change")
    );
    assert_eq!(mapping.target.id, X);
}

#[tokio::test]
async fn clock_skew_and_slow_append_cannot_choose_between_incarnations() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .legacy(
            2,
            RENAME,
            vec![table(X, "renamed"), table(Y, "name")],
            false,
        )
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
        .grant(
            "near",
            grant("near", "c.s.name", Type::Table, "SELECT", RENAME + 100),
            RENAME + 100,
        )
        .await;
    fixture
        .grant(
            "delayed",
            grant("delayed", "c.s.name", Type::Table, "SELECT", ADMISSION),
            REUSE,
        )
        .await;
    let report = fixture.report(options()).await;
    assert!(report.plan.history_derived_mappings.is_empty());
    for id in ["near", "delayed"] {
        assert!(finding(&report, "clock_skew_ambiguous_history", Some(id)));
    }
}

#[tokio::test]
async fn incomplete_catalog_history_needs_exact_approval_and_wrong_scope_is_refused() {
    let mut fixture = Fixture::default();
    let ancestor = fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .legacy(2, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.delete(&ancestor).await;
    fixture.principal("p", PrincipalKind::User, true).await;
    let row = grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", row.clone(), ADMISSION).await;
    let report = fixture.report(options()).await;
    assert!(finding(
        &report,
        "retained_legacy_history_incomplete",
        Some("g")
    ));
    assert!(report.plan.history_derived_mappings.is_empty());
    for (event, scope) in [("admit", "wrong-workspace"), ("wrong-event", "ws")] {
        let (storage, backend) = fixture.reader(None);
        let result = plan(
            storage,
            PlanOptions {
                approvals: Some(approval(&row, event, X, scope)),
                ..options()
            },
        )
        .await;
        assert!(result.is_err());
        backend.assert_read_only();
    }
    let report = fixture
        .report(PlanOptions {
            approvals: Some(approval(&row, "admit", X, "ws")),
            ..options()
        })
        .await;
    assert!(report.plan.history_derived_mappings.is_empty());
    assert_eq!(report.plan.operator_approved_mappings[0].target.id, X);
}

#[tokio::test]
async fn unbound_null_parent_browse_groups_and_inert_rows_are_reported() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], true).await;
    fixture.principal("p", PrincipalKind::User, false).await;
    fixture
        .principal("group", PrincipalKind::Group, false)
        .await;
    for (id, kind, target) in [("bs", Type::Schema, "s"), ("bt", Type::Table, X)] {
        fixture
            .grant(id, grant(id, target, kind, "BROWSE", ADMISSION), ADMISSION)
            .await;
    }
    fixture
        .grant(
            "group-grant",
            GrantRecord {
                principal_id: "group".into(),
                ..grant("group-grant", X, Type::Table, "SELECT", ADMISSION)
            },
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "inactive",
            GrantRecord {
                lifecycle_state: LifecycleState::Disabled,
                ..grant("inactive", X, Type::Table, "SELECT", ADMISSION)
            },
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "missing-schema",
            grant(
                "missing-schema",
                "default.missing.name",
                Type::Table,
                "SELECT",
                ADMISSION,
            ),
            ADMISSION,
        )
        .await;
    let report = fixture.report(options()).await;
    assert!(finding(&report, "unbound_principal", None));
    assert!(finding(&report, "null_parent_namespace", None));
    assert!(finding(
        &report,
        "schema_or_table_browse_requires_disposition",
        Some("bs")
    ));
    assert!(finding(
        &report,
        "schema_or_table_browse_requires_disposition",
        Some("bt")
    ));
    assert!(finding(
        &report,
        "name_unresolved_at_admission",
        Some("missing-schema")
    ));
    assert!(
        report
            .plan
            .group_grants
            .iter()
            .any(|f| f.grant_id.as_deref() == Some("group-grant"))
    );
    assert!(
        report
            .plan
            .inert_grants
            .iter()
            .any(|f| f.reason == "inactive_grant")
    );
    assert!(report.plan.history_derived_mappings.is_empty());
}

#[tokio::test]
async fn incomplete_metastore_history_has_no_proposals_or_impact() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture.principal("p", PrincipalKind::User, false).await;
    fixture
        .grant(
            "g1",
            grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "g2",
            grant("g2", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    fixture
        .grant(
            "direct",
            grant("direct", X, Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    fixture.delete("ledger/metastore/g1.json").await;
    let plan = fixture.report(options()).await;
    assert!(finding(&plan, "incomplete_metastore_history", None));
    assert!(finding(&plan, "effective_admission_unproven", Some("g2")));
    assert!(finding(
        &plan,
        "effective_admission_unproven",
        Some("direct")
    ));
    assert!(plan.plan.history_derived_mappings.is_empty());
    assert!(plan.plan.direct_immutable_id_grants.is_empty());
    let impact = serde_json::to_value(&plan.plan.impact).unwrap();
    assert_eq!(impact["status"], "incomplete");
    assert_eq!(impact["additions"], json!([]));
    assert_eq!(impact["removals"], json!([]));
}

#[tokio::test]
async fn moving_catalog_cut_is_refused() {
    let fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    let path = format!(
        "{}/{}",
        fixture.writer().scope().prefix(),
        history::pointer_path(CatalogAuthorityKind::Legacy)
    );
    let (storage, backend) = fixture.reader(Some((path, 1)));
    let error = plan(storage, options()).await.unwrap_err();
    assert!(matches!(error, CatalogError::CasFailed { .. }));
    backend.assert_read_only();
}

#[tokio::test]
async fn unresolved_owned_slot_pre_marker_refuses_without_put_delete_or_settlement() {
    let fixture = Fixture::default();
    let writer = fixture.writer();
    activate_ledger_protocol(&writer, drain()).await.unwrap();
    let slot = "ledger/metastore-sequences/00000000000000000001.event_id";
    writer
        .put_raw(slot, "orphan".into(), WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    assert!(writer.head_raw(FORMAT_MARKER_PATH).await.unwrap().is_none());
    let (storage, backend) = fixture.reader(None);
    let error = plan(storage, options()).await.unwrap_err();
    assert!(error.to_string().contains("Unresolved"), "{error}");
    backend.assert_read_only();
    assert_eq!(
        writer.get_raw(slot).await.unwrap(),
        Bytes::from_static(b"orphan")
    );
    for path in [
        "ledger/metastore/orphan.json",
        MIGRATION_WATERMARK_PATHS[0],
        MIGRATION_WATERMARK_PATHS[1],
        FORMAT_MARKER_PATH,
    ] {
        assert!(writer.head_raw(path).await.unwrap().is_none(), "{path}");
    }
}

struct NoNotify;

impl CatalogProjectionNotifier for NoNotify {
    fn notify(&self, _: &ProjectionIntentV1) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn control_v1_reads_selected_authority_without_legacy_projection() {
    let mut fixture = Fixture::default();
    let storage = fixture.writer();
    let store =
        ControlCatalogAuthority::new(storage.clone(), StateScope::new("acme", "ws", "catalog"))
            .unwrap()
            .with_projection_notifier(Arc::new(NoNotify));
    let source = store
        .create_catalog("source", None, WriteOptions::default())
        .await
        .unwrap();
    let now = Utc::now().timestamp_millis();
    fixture.principal("p", PrincipalKind::User, false).await;
    fixture
        .grant(
            "admit",
            grant("g", "source", Type::Catalog, "SELECT", now + 3_000),
            now + 3_000,
        )
        .await;
    let control = || PlanOptions {
        authority: CatalogAuthorityKind::ControlV1,
        ..options()
    };
    let report = fixture.report(control()).await;
    assert_eq!(report.plan.history_derived_mappings[0].target.id, source.id);
    store
        .patch_catalog(
            "source",
            CatalogPatch {
                new_name: Some("renamed".into()),
                ..Default::default()
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    let current = store
        .create_catalog("source", None, WriteOptions::default())
        .await
        .unwrap();
    let report = fixture.report(control()).await;
    let target = serde_json::to_value(&report).unwrap();
    assert_eq!(
        target["plan"]["impact"]["legacy_baseline_by_grant_id"]["g"]["target"]["object_id"],
        current.id
    );
    let state = history::read(&storage, CatalogAuthorityKind::ControlV1, None, None)
        .await
        .unwrap();
    assert_eq!(
        matching_names(&state.current, Type::Catalog, "source")[0]
            .0
            .id,
        current.id
    );
    assert!(
        storage
            .head_raw(&history::pointer_path(CatalogAuthorityKind::Legacy))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn impact_distinguishes_inheritance_usage_gates_and_narrower_manage() {
    let mut fixture = Fixture::default();
    fixture
        .legacy(1, OLD, vec![table(X, "x"), table(Y, "y")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture.principal("other", PrincipalKind::User, true).await;
    for row in [
        grant("use-c", CAT, Type::Catalog, "USE_CATALOG", ADMISSION),
        grant("use-s", SCHEMA, Type::Schema, "USE_SCHEMA", ADMISSION),
        grant("manage", X, Type::Table, "MANAGE", ADMISSION),
        grant("container-select", "c", Type::Catalog, "SELECT", ADMISSION),
        GrantRecord {
            principal_id: "other".into(),
            ..grant("no-usage", Y, Type::Table, "SELECT", ADMISSION)
        },
    ] {
        fixture
            .grant(&format!("admit-{}", row.grant_id), row, ADMISSION)
            .await;
    }
    let doc = serde_json::to_value(fixture.report(options()).await).unwrap();
    let change = |direction: &str, id: &str, target: &str, capability: &str, reason: &str| {
        doc["plan"]["impact"][direction]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| {
                row["principal_id"] == id
                    && row["object"]["object_id"] == target
                    && row["capability"] == capability
                    && row["reason"] == reason
            })
    };
    assert!(
        change("additions", "p", Y, "SELECT", "typed_policy"),
        "{doc}"
    );
    assert!(
        change("removals", "p", X, "MODIFY", "narrower_manage"),
        "{doc}"
    );
    assert!(
        change("removals", "other", Y, "SELECT", "usage_gate"),
        "{doc}"
    );
}

#[tokio::test]
async fn landed_pre_marker_pending_event_is_not_rolled_forward() {
    let fixture = Fixture::default();
    let writer = fixture.writer();
    let scope = ControlPlaneScope::new("acme", "ws", "ws").unwrap();
    let event = MetastoreEvent::new_scoped(&scope, "landed", 1, MetastoreMutation::AppendAborted);
    for (path, contents) in [
        (
            "ledger/metastore-sequences/00000000000000000001.event_id",
            Bytes::from_static(b"landed"),
        ),
        (
            "ledger/metastore/landed.json",
            serde_json::to_vec(&event).unwrap().into(),
        ),
        (
            MIGRATION_WATERMARK_PATHS[1],
            serde_json::to_vec(&json!({"event_id": "landed", "sequence": 1}))
                .unwrap()
                .into(),
        ),
    ] {
        writer
            .put_raw(path, contents, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    let (reader, backend) = fixture.reader(None);
    let error = plan(reader, options()).await.unwrap_err();
    assert!(error.to_string().contains("CatchingUp"), "{error}");
    backend.assert_read_only();
    assert!(
        writer
            .head_raw(MIGRATION_WATERMARK_PATHS[0])
            .await
            .unwrap()
            .is_none()
    );
}

#[cfg(feature = "test-utils")]
#[tokio::test]
#[allow(clippy::await_holding_invalid_type)] // The synthetic commit clock is current-thread only.
async fn control_v1_renamed_identity_is_proven_from_retained_ancestry() {
    use arco_core::test_inputs::FixedInputs;

    let mut fixture = Fixture::default();
    let storage = fixture.writer();
    let store =
        ControlCatalogAuthority::new(storage.clone(), StateScope::new("acme", "ws", "catalog"))
            .unwrap()
            .with_projection_notifier(Arc::new(NoNotify));
    let x = {
        let _clock = FixedInputs::at(DateTime::from_timestamp_millis(OLD).unwrap());
        store
            .create_catalog("old", None, WriteOptions::default())
            .await
            .unwrap()
    };
    let y = {
        let _clock = FixedInputs::at(DateTime::from_timestamp_millis(REUSE).unwrap());
        store
            .patch_catalog(
                "old",
                CatalogPatch {
                    new_name: Some("renamed".into()),
                    ..Default::default()
                },
                WriteOptions::default(),
            )
            .await
            .unwrap();
        store
            .create_catalog("old", None, WriteOptions::default())
            .await
            .unwrap()
    };
    fixture.principal("p", PrincipalKind::User, false).await;
    fixture
        .grant(
            "admit",
            grant("g", "old", Type::Catalog, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let control = || PlanOptions {
        authority: CatalogAuthorityKind::ControlV1,
        ..options()
    };
    let report = fixture.report(control()).await;
    let mapping = &report.plan.history_derived_mappings[0];
    assert_eq!(mapping.target.id, x.id);
    assert_ne!(mapping.target.id, y.id);
    let Proof::RetainedCatalogHistory { revisions, .. } = &mapping.proof else {
        panic!("expected authenticated history")
    };
    assert_eq!(revisions.len(), 3);
    let oldest = revisions.last().unwrap();
    fixture
        .delete(&crate::state_store::ControlMvpPaths::new("catalog").manifest_object(&oldest.id))
        .await;
    let report = fixture.report(control()).await;
    assert!(report.plan.history_derived_mappings.is_empty());
    assert!(finding(
        &report,
        "retained_control_history_incomplete",
        Some("g")
    ));
}

#[tokio::test]
async fn competing_historical_name_matches_are_not_resolved_by_current_uniqueness() {
    let mut fixture = Fixture::default();
    fixture
        .legacy(1, OLD, vec![table(X, "name"), table(Y, "name")], false)
        .await;
    fixture
        .legacy(2, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, false).await;
    fixture
        .grant(
            "admit",
            grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let report = fixture.report(options()).await;
    assert!(report.plan.history_derived_mappings.is_empty());
    assert!(finding(&report, "ambiguous_historical_name", Some("g")));
    let [row] = report.plan.unresolved_grants.as_slice() else {
        panic!("expected unresolved evidence")
    };
    assert_eq!(row.admission_event_id.as_deref(), Some("admit"));
    assert_eq!(
        row.legacy_row_sha256,
        deterministic_hash(&row.legacy_grant).unwrap()
    );
}

#[tokio::test]
async fn retained_owned_intent_disagreement_is_refused() {
    let mut fixture = Fixture::default();
    fixture.principal("p", PrincipalKind::User, true).await;
    let path = "ledger/metastore/admit.json";
    fixture
        .grant(
            "admit",
            grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let writer = fixture.writer();
    let mut event: MetastoreEvent =
        serde_json::from_slice(&writer.get_raw(path).await.unwrap()).unwrap();
    let MetastoreMutation::GrantUpserted(ref mut row) = event.mutation else {
        panic!("grant event fixture")
    };
    row.privilege = "MODIFY".into();
    writer
        .put_raw(
            path,
            serde_json::to_vec(&event).unwrap().into(),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    let (storage, backend) = fixture.reader(None);
    let error = plan(storage, options()).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("retained intent disagrees with event admit"),
        "{error}"
    );
    backend.assert_read_only();
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn metastore_scope_reads_its_own_tenants_principals_without_writes() {
    use crate::metastore::events::GrantIdentityCut;
    use crate::state_store::principal_authority::IdentityMutation;

    let fixture = Fixture::default();
    let tenant =
        PrincipalIdentityStore::new(IdentityStorage::new(fixture.backend.clone(), "acme").unwrap())
            .unwrap();
    let (principal, token) = tenant
        .commit(
            IdentityMutation::Create {
                name: "fixture-human".into(),
                kind: PrincipalKind::User,
            },
            None,
        )
        .await
        .unwrap();
    let scope = ControlPlaneScope::new("acme", "query-workspace", "metastore").unwrap();
    let writer = ScopedStorage::new_metastore_scoped(fixture.backend.clone(), &scope).unwrap();
    write_legacy_genesis(&writer).await;
    let row = GrantRecord {
        principal_id: principal.principal_id.clone(),
        identity_cut: Some(GrantIdentityCut {
            tenant_id: "acme".into(),
            identity_manifest_id: token.authority_manifest_id().into(),
            identity_sequence: token.logical_sequence(),
            membership_revision: 0,
        }),
        ..grant("admin", "metastore", Type::Metastore, "MANAGE", ADMISSION)
    };
    MetastoreLedger::new(writer)
        .unwrap()
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "admin",
            1,
            MetastoreMutation::GrantUpserted(row),
        ))
        .await
        .unwrap();
    let (_, backend) = fixture.reader(None);
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope).unwrap();
    let report = plan(storage, options()).await.unwrap();
    backend.assert_read_only();
    assert_eq!(
        report
            .plan
            .pre_state
            .tenant_identity_head
            .as_ref()
            .unwrap()
            .manifest_id,
        token.authority_manifest_id()
    );
    assert!(
        report
            .plan
            .blockers
            .iter()
            .any(|row| row.reason == "unbound_principal"
                && row.principal_id.as_deref() == Some(principal.principal_id.as_str()))
    );
    assert!(finding(
        &report,
        "direct_id_kind_unsupported",
        Some("admin")
    ));
    assert!(report.has_blockers());
    let impact = serde_json::to_value(report.plan.impact).unwrap();
    assert_eq!(impact["status"], "incomplete");
    let manage_loss = |row: &Value| {
        row["principal_id"] == principal.principal_id
            && row["object"]["object_type"] == "METASTORE"
            && row["object"]["object_id"] == "metastore"
            && row["capability"] == "MANAGE"
    };
    assert!(impact["removals"].as_array().unwrap().iter().any(|row| {
        manage_loss(row)
            && row["reason"] == "unbound_principal"
            && row["legacy_matching_grant_ids"] == json!(["admin"])
    }));
    assert!(
        !impact["conditional_removals"]
            .as_array()
            .unwrap()
            .iter()
            .any(manage_loss)
    );
}

async fn write_legacy_genesis(storage: &ScopedStorage) {
    let pointer = DomainManifestPointer::new(CatalogDomain::Catalog);
    for (path, payload) in [
        (
            pointer.manifest_path.clone(),
            serde_json::to_vec(&CatalogDomainManifest::new()).unwrap(),
        ),
        (
            history::pointer_path(CatalogAuthorityKind::Legacy),
            serde_json::to_vec(&pointer).unwrap(),
        ),
    ] {
        storage
            .put_raw(&path, payload.into(), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn only_a_selected_positive_legacy_genesis_is_empty_evidence() {
    let fixture = Fixture::default();
    let missing = fixture.report(options()).await;
    assert!(missing.has_blockers());
    assert!(missing.plan.pre_state.catalog_objects_sha256.is_none());
    write_legacy_genesis(&fixture.writer()).await;
    let positive = fixture.report(options()).await;
    assert!(!positive.has_blockers());
    assert!(positive.plan.pre_state.catalog_objects_sha256.is_some());
    assert_eq!(
        positive.plan.pre_state.catalog_head.unwrap().id,
        crate::manifest::INITIAL_MANIFEST_ID
    );
}

#[tokio::test]
async fn missing_selected_pointer_never_uses_retained_objects_or_other_authority() {
    for selected in [
        CatalogAuthorityKind::Legacy,
        CatalogAuthorityKind::ControlV1,
    ] {
        let mut fixture = Fixture::default();
        fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
        let writer = fixture.writer();
        let store =
            ControlCatalogAuthority::new(writer.clone(), StateScope::new("acme", "ws", "catalog"))
                .unwrap()
                .with_projection_notifier(Arc::new(NoNotify));
        store
            .create_catalog("c", None, WriteOptions::default())
            .await
            .unwrap();
        fixture.principal("p", PrincipalKind::User, false).await;
        fixture
            .grant(
                "grant-c",
                grant("g", "c", Type::Catalog, "SELECT", ADMISSION),
                ADMISSION,
            )
            .await;
        let selected_path = history::pointer_path(selected);
        fixture.delete(&selected_path).await;
        let report = fixture
            .report(PlanOptions {
                authority: selected,
                ..options()
            })
            .await;
        assert!(finding(&report, "catalog_authority_pointer_missing", None));
        assert!(report.plan.pre_state.catalog_head.is_none());
        assert!(report.plan.pre_state.catalog_objects_sha256.is_none());
        assert!(report.plan.history_derived_mappings.is_empty());
        assert!(report.plan.operator_approved_mappings.is_empty());
        assert_eq!(
            serde_json::to_value(&report.plan.impact).unwrap()["status"],
            "incomplete"
        );
    }
}

#[tokio::test]
async fn selected_legacy_snapshot_must_authenticate_inventory() {
    for corruption in [
        "zero",
        "missing_snapshot",
        "missing_checksum",
        "checksum",
        "version",
        "size",
        "rows",
    ] {
        let fixture = Fixture::default();
        let path = fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
        let writer = fixture.writer();
        let mut manifest: CatalogDomainManifest =
            serde_json::from_slice(&writer.get_raw(&path).await.unwrap()).unwrap();
        let snapshot = manifest.snapshot.as_mut().unwrap();
        let table_file = snapshot
            .files
            .iter_mut()
            .find(|file| file.path == "tables.parquet")
            .unwrap();
        match corruption {
            "zero" => manifest.snapshot_version = 0,
            "missing_snapshot" => manifest.snapshot = None,
            "missing_checksum" => table_file.checksum_sha256.clear(),
            "checksum" => table_file.checksum_sha256 = "0".repeat(64),
            "version" => snapshot.version += 1,
            "size" => {
                table_file.byte_size += 1;
                snapshot.total_bytes += 1;
            }
            "rows" => {
                table_file.row_count += 1;
                snapshot.total_rows += 1;
            }
            _ => unreachable!(),
        }
        writer
            .put_raw(
                &path,
                serde_json::to_vec(&manifest).unwrap().into(),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        let (storage, backend) = fixture.reader(None);
        assert!(plan(storage, options()).await.is_err(), "{corruption}");
        backend.assert_read_only();
    }
}

#[tokio::test]
async fn both_present_uses_the_selected_root_and_control_pointer_drift_refuses() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    let writer = fixture.writer();
    let store =
        ControlCatalogAuthority::new(writer.clone(), StateScope::new("acme", "ws", "catalog"))
            .unwrap()
            .with_projection_notifier(Arc::new(NoNotify));
    let newest = store
        .create_catalog("c", None, WriteOptions::default())
        .await
        .unwrap();
    fixture.principal("p", PrincipalKind::User, false).await;
    fixture
        .grant(
            "grant-c",
            grant("g", "c", Type::Catalog, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    for (authority, expected) in [
        (CatalogAuthorityKind::Legacy, CAT),
        (CatalogAuthorityKind::ControlV1, newest.id.as_str()),
    ] {
        let report = fixture
            .report(PlanOptions {
                authority,
                ..options()
            })
            .await;
        let json = serde_json::to_value(report).unwrap();
        assert_eq!(
            json["plan"]["impact"]["legacy_baseline_by_grant_id"]["g"]["target"]["object_id"],
            expected
        );
    }
    let pointer = history::pointer_path(CatalogAuthorityKind::ControlV1);
    let (storage, backend) =
        fixture.reader(Some((format!("{}/{pointer}", writer.scope().prefix()), 1)));
    let error = plan(
        storage,
        PlanOptions {
            authority: CatalogAuthorityKind::ControlV1,
            ..options()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, CatalogError::CasFailed { .. }));
    backend.assert_read_only();
}

#[tokio::test]
async fn missing_legacy_baseline_yields_only_conditional_changes_with_row_provenance() {
    let mut fixture = Fixture::default();
    fixture
        .legacy(1, OLD, vec![table(X, "renamed")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    for row in [
        grant("catalog-gate", CAT, Type::Catalog, "USE_CATALOG", ADMISSION),
        grant("schema-gate", SCHEMA, Type::Schema, "USE_SCHEMA", ADMISSION),
        grant("unmodeled", X, Type::Table, "NOT_IN_THE_MODEL", ADMISSION),
    ] {
        fixture.grant(&row.grant_id.clone(), row, ADMISSION).await;
    }
    let named = grant("legacy-g", "c.s.missing", Type::Table, "SELECT", ADMISSION);
    fixture.grant("admit", named.clone(), ADMISSION).await;
    let report = fixture
        .report(PlanOptions {
            approvals: Some(approval(&named, "admit", X, "ws")),
            ..options()
        })
        .await;
    assert!(report.has_blockers());
    let output = serde_json::to_value(report).unwrap();
    let plan = &output["plan"];
    let impact = &plan["impact"];
    assert_eq!(impact["status"], "incomplete");
    assert_eq!(
        impact["legacy_baseline_by_grant_id"]["legacy-g"]["kind"],
        "missing"
    );
    assert_eq!(impact["potential_removals"], json!([]));
    assert!(
        impact["unquantifiable_legacy_rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["grant_id"] == "legacy-g"
                && row["reason"] == "legacy_baseline_target_missing")
    );
    assert!(
        impact["unquantifiable_legacy_rows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["grant_id"] == "unmodeled" && row["reason"] == "unmodeled_grant")
    );
    assert_eq!(impact["additions"], json!([]));
    assert!(
        impact["conditional_additions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| {
                row["capability"] == "SELECT"
                    && row["object"]["object_id"] == X
                    && row["release2_chain_grant_ids"]
                        == json!(["catalog-gate", "legacy-g", "schema-gate"])
            })
    );
    assert!(
        impact["incomplete"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["grant_id"] == "unmodeled")
    );
    assert_eq!(
        plan["direct_immutable_id_grants"].as_array().unwrap().len(),
        2
    );
}

#[tokio::test]
async fn overlapping_direct_grant_prevents_false_loss_when_a_name_maps_elsewhere() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .legacy(2, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    for (id, key, kind, privilege) in [
        ("gate-c", CAT, Type::Catalog, "USE_CATALOG"),
        ("gate-s", SCHEMA, Type::Schema, "USE_SCHEMA"),
        ("admit", "c.s.name", Type::Table, "SELECT"),
        ("independent-y", Y, Type::Table, "SELECT"),
    ] {
        let at = if id == "independent-y" {
            REUSE + 3_000
        } else {
            ADMISSION
        };
        fixture
            .grant(id, grant(id, key, kind, privilege, at), at)
            .await;
    }
    let output = serde_json::to_value(fixture.report(options()).await).unwrap();
    let impact = &output["plan"]["impact"];
    assert_eq!(impact["status"], "complete");
    assert!(
        !impact["removals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| { row["capability"] == "SELECT" && row["object"]["object_id"] == Y })
    );
    assert!(impact["additions"].as_array().unwrap().iter().any(|row| {
        row["capability"] == "SELECT"
            && row["object"]["object_id"] == X
            && row["release2_chain_grant_ids"] == json!(["admit", "gate-c", "gate-s"])
    }));
}

#[tokio::test]
async fn ambiguous_legacy_rows_expose_only_possible_losses_in_stable_order() {
    let mut impacts = Vec::new();
    for reverse in [false, true] {
        let mut fixture = Fixture::default();
        let mut tables = vec![table(X, "name"), table(Y, "name")];
        if reverse {
            tables.reverse();
        }
        fixture.legacy(1, OLD, tables, false).await;
        let mut principals = ["other", "p"];
        if reverse {
            principals.reverse();
        }
        for id in principals {
            fixture.principal(id, PrincipalKind::User, true).await;
        }
        let mut grants = [
            ("z-possible", "p", "c.s.name", Type::Table, "MODIFY"),
            ("a-possible", "p", "c.s.name", Type::Table, "SELECT"),
            ("other-z", "other", "c.s.name", Type::Table, "SELECT"),
            ("other-a", "other", "c.s.name", Type::Table, "SELECT"),
            ("gate-c", "p", CAT, Type::Catalog, "USE_CATALOG"),
            ("gate-s", "p", SCHEMA, Type::Schema, "USE_SCHEMA"),
            ("verified-y", "p", Y, Type::Table, "SELECT"),
        ];
        if reverse {
            grants.reverse();
        }
        for (id, principal, target, kind, privilege) in grants {
            let row = GrantRecord {
                principal_id: principal.into(),
                ..grant(id, target, kind, privilege, ADMISSION)
            };
            fixture.grant(id, row, ADMISSION).await;
        }
        let report = fixture.report(options()).await;
        assert!(report.has_blockers());
        assert!(report.plan.history_derived_mappings.is_empty());
        for id in ["a-possible", "z-possible", "other-a", "other-z"] {
            assert!(finding(&report, "ambiguous_historical_name", Some(id)));
        }
        assert_eq!(
            serde_json::to_vec(&report).unwrap(),
            serde_json::to_vec(&fixture.report(options()).await).unwrap()
        );
        let output = serde_json::to_value(report).unwrap();
        let impact = &output["plan"]["impact"];
        assert_eq!(impact["status"], "incomplete");
        let select_losses = impact["potential_removals"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["capability"] == "SELECT")
            .collect::<Vec<_>>();
        let [other_x, only, other_y] = select_losses.as_slice() else {
            panic!("expected one possible SELECT loss for p and two for other: {impact}");
        };
        for (row, id) in [(other_x, X), (other_y, Y)] {
            assert_eq!(row["principal_id"], "other");
            assert_eq!(row["object"]["object_id"], id);
            assert_eq!(
                row["possible_legacy_rows"],
                json!([
                    {"grant_id": "other-a", "principal_id": "other", "reason": "legacy_baseline_target_ambiguous"},
                    {"grant_id": "other-z", "principal_id": "other", "reason": "legacy_baseline_target_ambiguous"}
                ])
            );
        }
        assert_eq!(only["principal_id"], "p");
        assert_eq!(only["object"]["object_id"], X);
        assert_eq!(
            only["possible_legacy_rows"],
            json!([
                {"grant_id": "a-possible", "principal_id": "p", "reason": "legacy_baseline_target_ambiguous"}
            ])
        );
        for direction in ["removals", "conditional_removals"] {
            assert!(
                !impact[direction]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["capability"] == "SELECT")
            );
        }
        impacts.push((
            impact.clone(),
            output["plan"]["pre_state"]["catalog_objects_sha256"].clone(),
        ));
    }
    assert_eq!(impacts[0], impacts[1]);
}

#[tokio::test]
async fn direct_proven_and_approved_rows_expose_one_duplicate_destination() {
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture.principal("p", PrincipalKind::User, true).await;
    let approved = grant("a-approved", "c.s.name", Type::Table, "SELECT", ADMISSION);
    let direct = grant("m-direct", X, Type::Table, "select", ADMISSION);
    let inert = GrantRecord {
        lifecycle_state: LifecycleState::Deleted,
        ..grant("deleted", X, Type::Table, "SELECT", ADMISSION)
    };
    for row in [
        direct.clone(),
        inert,
        grant("z-historical", "c.s.name", Type::Table, "SELECT", ADMISSION),
        approved.clone(),
        grant("gate-c", CAT, Type::Catalog, "USE_CATALOG", ADMISSION),
        grant("gate-s", SCHEMA, Type::Schema, "USE_SCHEMA", ADMISSION),
    ] {
        fixture.grant(&row.grant_id.clone(), row, ADMISSION).await;
    }
    fixture.grant("repeat-direct", direct, REUSE).await;
    let report = fixture
        .report(PlanOptions {
            approvals: Some(approval(&approved, "a-approved", X, "ws")),
            ..options()
        })
        .await;
    assert!(report.has_blockers());
    assert!(
        report.plan.blockers.is_empty(),
        "{:?}",
        report.plan.blockers
    );
    assert_eq!(report.plan.history_derived_mappings.len(), 1);
    assert_eq!(report.plan.operator_approved_mappings.len(), 1);
    for mapping in report
        .plan
        .history_derived_mappings
        .iter()
        .chain(&report.plan.operator_approved_mappings)
    {
        assert!(
            mapping
                .destination_rows
                .iter()
                .any(|row| row.grant_id == "m-direct")
        );
    }
    let output = serde_json::to_value(report).unwrap();
    assert_eq!(
        output["plan"]["duplicate_destination_evidence"],
        json!([{
            "target": {"object_type": "TABLE", "object_id": X},
            "principal_id": "p",
            "privilege": "SELECT",
            "grant_ids": ["a-approved", "m-direct", "z-historical"]
        }])
    );
    let impact = &output["plan"]["impact"];
    assert_eq!(impact["status"], "complete");
    for direction in ["additions", "removals", "potential_removals"] {
        assert!(
            !impact[direction]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["capability"] == "SELECT")
        );
    }
}

#[tokio::test]
async fn legacy_regression_stops_only_proofs_that_need_the_bad_edge() {
    let mut fixture = Fixture::default();
    fixture
        .legacy(1, ADMISSION, vec![table(Y, "name")], false)
        .await;
    let margin = options().clock_skew_ms.unwrap();
    let recent_admission = RENAME + 2_010;
    let landing_at_equality = recent_admission - 2 * margin;
    let affected_base = fixture.legacy(2, OLD, vec![table(X, "name")], false).await;
    let recent_base = fixture
        .legacy(3, RENAME, vec![table(X, "name")], false)
        .await;
    let prefix = fixture.writer().scope().prefix().clone();
    fixture
        .stamps
        .insert(format!("{prefix}/{affected_base}"), OLD + 10);
    let recent_path = format!("{prefix}/{recent_base}");
    fixture
        .stamps
        .insert(recent_path.clone(), landing_at_equality - 1);
    fixture
        .legacy(4, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    for (id, stamp) in [
        ("recent", recent_admission),
        ("needs_bad_edge", ADMISSION),
        ("older", OLD - 5_000),
    ] {
        fixture
            .grant(
                id,
                grant(id, "c.s.name", Type::Table, "SELECT", stamp),
                stamp,
            )
            .await;
    }

    let report = fixture.report(options()).await;
    assert_eq!(
        report.plan.pre_state.catalog_history_boundary,
        Some("catalog_chronology_regressed")
    );
    assert!(!finding(
        &report,
        "catalog_chronology_regressed",
        Some("recent")
    ));
    for id in ["needs_bad_edge", "older"] {
        assert!(
            finding(&report, "catalog_chronology_regressed", Some(id)),
            "{id}"
        );
    }
    let [recent] = report.plan.history_derived_mappings.as_slice() else {
        panic!("expected one proof that closes above the bad edge");
    };
    assert_eq!(recent.pre_state.legacy_grant.grant_id, "recent");
    assert_eq!(recent.target.id, X);
    let Proof::RetainedCatalogHistory {
        lower_bound_ms,
        revisions,
        ..
    } = &recent.proof
    else {
        panic!("expected retained legacy witnesses");
    };
    assert_eq!(landing_at_equality - 1 + margin, lower_bound_ms - 1);
    assert_eq!(
        serde_json::to_value(&revisions[1]).unwrap()["manifest_last_modified_ms"],
        landing_at_equality - 1,
    );
    assert_eq!(
        revisions
            .iter()
            .map(|revision| revision.id.clone())
            .collect::<Vec<_>>(),
        [4, 3, 2].map(format_manifest_id)
    );

    fixture.stamps.insert(recent_path, landing_at_equality);
    let report = fixture.report(options()).await;
    assert!(report.plan.history_derived_mappings.is_empty());
    assert!(finding(
        &report,
        "catalog_chronology_regressed",
        Some("recent")
    ));
}

#[tokio::test]
async fn legacy_reports_missing_rows_and_the_older_chronology_failure() {
    for (regression, expected_reason, last) in [
        (true, "catalog_chronology_regressed", 2),
        (false, "retained_legacy_genesis_invalid", 1),
    ] {
        let mut fixture = Fixture::default();
        let first = fixture
            .legacy(
                1,
                if regression { ADMISSION } else { OLD - 1 },
                vec![table(X, "name")],
                false,
            )
            .await;
        let writer = fixture.writer();
        if !regression {
            let genesis_path = CatalogPaths::domain_manifest_snapshot(
                CatalogDomain::Catalog,
                crate::manifest::INITIAL_MANIFEST_ID,
            );
            let invalid_genesis = CatalogDomainManifest {
                snapshot_path: "invalid-zero-state".into(),
                updated_at: DateTime::from_timestamp_millis(OLD - 2).unwrap(),
                ..CatalogDomainManifest::new()
            };
            let bytes = serde_json::to_vec(&invalid_genesis).unwrap();
            let mut first_manifest: CatalogDomainManifest =
                serde_json::from_slice(&writer.get_raw(&first).await.unwrap()).unwrap();
            first_manifest.parent_hash = Some(compute_manifest_hash(&bytes));
            for (path, payload) in [
                (genesis_path, bytes),
                (first, serde_json::to_vec(&first_manifest).unwrap()),
            ] {
                writer
                    .put_raw(&path, payload.into(), WritePrecondition::None)
                    .await
                    .unwrap();
            }
        }
        fixture.legacy(2, OLD, vec![table(X, "name")], false).await;
        let unreadable = fixture
            .legacy(3, RENAME, vec![table(X, "name")], false)
            .await;
        let head = fixture
            .legacy(4, REUSE, vec![table(X, "name")], false)
            .await;
        let unreadable: CatalogDomainManifest =
            serde_json::from_slice(&writer.get_raw(&unreadable).await.unwrap()).unwrap();
        fixture
            .delete(&format!(
                "{}/tables.parquet",
                unreadable.snapshot_path.trim_end_matches('/')
            ))
            .await;
        fixture
            .stamps
            .insert(format!("{}/{head}", writer.scope().prefix()), REUSE + 10);

        fixture.principal("p", PrincipalKind::User, true).await;
        for (id, stamp) in [
            ("recent", REUSE + 4_000),
            ("needs_chronology", REUSE + 2_000),
            ("needs_rows", RENAME + 4_000),
            // The upper bound reaches the malformed genesis stamp, but
            // remains older than the last valid child in either case.
            ("older", OLD - 1_002),
        ] {
            fixture
                .grant(
                    id,
                    grant(id, "c.s.name", Type::Table, "SELECT", stamp),
                    stamp,
                )
                .await;
        }

        let report = fixture.report(options()).await;
        assert!(finding(&report, expected_reason, Some("needs_chronology")));
        assert!(finding(&report, expected_reason, Some("older")));
        assert!(finding(
            &report,
            "retained_catalog_rows_unavailable",
            Some("needs_rows")
        ));
        let [recent] = report.plan.history_derived_mappings.as_slice() else {
            panic!("only the row with independent landing and complete snapshot evidence can map");
        };
        assert_eq!(recent.pre_state.legacy_grant.grant_id, "recent");
        assert_eq!(recent.target.id, X);
        let output = serde_json::to_value(&report).unwrap();
        let pre = &output["plan"]["pre_state"];
        assert_eq!(
            pre["catalog_history_chronology_boundary"]["reason"],
            expected_reason
        );
        assert_eq!(
            pre["catalog_history_chronology_boundary"]["last_authenticated_manifest"]["id"],
            format_manifest_id(last)
        );
        assert_eq!(
            pre["catalog_history_rows_unavailable_at"]["id"],
            format_manifest_id(3)
        );
    }
}

#[tokio::test]
async fn legacy_landing_witness_preserves_recent_proofs_across_budget_and_truncation() {
    let mut fixture = Fixture::default();
    let mut paths = Vec::new();
    for sequence in 1..=130 {
        let stamp = OLD + i64::try_from(sequence).unwrap() * 2_000;
        let path = fixture
            .legacy(sequence, stamp, vec![table(X, "name")], false)
            .await;
        fixture.stamps.insert(
            format!("{}/{path}", fixture.writer().scope().prefix()),
            stamp + 10,
        );
        paths.push(path);
    }
    fixture.principal("p", PrincipalKind::User, true).await;
    let recent = OLD + 263_000;
    let approved = grant("approved", "c.s.name", Type::Table, "MODIFY", recent);
    for row in [
        grant("old", "c.s.name", Type::Table, "SELECT", OLD + 3_000),
        grant("old-direct", X, Type::Table, "MODIFY", OLD + 3_000),
        grant("recent", "c.s.name", Type::Table, "SELECT", recent),
        grant("direct", CAT, Type::Catalog, "USE_CATALOG", recent),
        approved.clone(),
    ] {
        let stamp = row.updated_at_ms;
        fixture.grant(&row.grant_id.clone(), row, stamp).await;
    }
    let options = || PlanOptions {
        approvals: Some(approval(&approved, "approved", X, "ws")),
        ..options()
    };
    for boundary in [
        "chronology_budget_exhausted",
        "retained_legacy_history_incomplete",
    ] {
        let report = fixture.report(options()).await;
        let [recent] = report.plan.history_derived_mappings.as_slice() else {
            panic!("recent proof should survive {boundary}");
        };
        assert_eq!(recent.pre_state.legacy_grant.grant_id, "recent");
        assert_eq!(recent.target.id, X);
        let Proof::RetainedCatalogHistory { revisions, .. } = &recent.proof else {
            panic!("expected a scoped chronology proof");
        };
        assert_eq!(
            revisions.iter().map(|rev| &rev.id).collect::<Vec<_>>(),
            [&format_manifest_id(130), &format_manifest_id(129)]
        );
        assert!(finding(&report, boundary, Some("old")));
        assert!(finding(
            &report,
            "direct_id_admission_unproven",
            Some("old-direct")
        ));
        assert!(!finding(&report, boundary, None));
        assert_eq!(
            report.plan.pre_state.catalog_history_boundary,
            Some(boundary)
        );
        assert_eq!(report.plan.direct_immutable_id_grants.len(), 1);
        assert_eq!(report.plan.operator_approved_mappings.len(), 1);
        if boundary == "chronology_budget_exhausted" {
            fixture.delete(&paths[119]).await;
        }
    }

    fixture
        .stamps
        .retain(|path, _| path.contains("/ledger/metastore/"));
    let report = fixture.report(options()).await;
    assert!(report.plan.history_derived_mappings.is_empty());
    assert!(finding(
        &report,
        "retained_legacy_history_incomplete",
        Some("recent")
    ));
    assert_eq!(report.plan.operator_approved_mappings.len(), 1);
}

#[cfg(feature = "test-utils")]
#[allow(clippy::await_holding_invalid_type, clippy::future_not_send)] // The fixture clock is current-thread only.
async fn long_control_history() -> (Fixture, String, Vec<String>) {
    use std::num::NonZeroU64;

    use arco_core::test_inputs::FixedInputs;

    use crate::state_store::{ControlMvpStateStore, TxnOptions};

    let fixture = Fixture::default();
    let storage = fixture.writer();
    let scope = StateScope::new("acme", "ws", "catalog");
    let authority = ControlCatalogAuthority::new(storage.clone(), scope.clone())
        .unwrap()
        .with_projection_notifier(Arc::new(NoNotify));
    let catalog = {
        let _clock = FixedInputs::at(DateTime::from_timestamp_millis(OLD).unwrap());
        authority
            .create_catalog("name", None, WriteOptions::default())
            .await
            .unwrap()
    };
    let store = ControlMvpStateStore::new(storage, scope)
        .unwrap()
        .with_checkpoint_interval(NonZeroU64::new(1).unwrap());
    let mut manifest_ids = Vec::new();
    for sequence in 1..=130 {
        let stamp = OLD + sequence * 2_000;
        let _clock = FixedInputs::at(DateTime::from_timestamp_millis(stamp).unwrap());
        let outcome = store
            .begin_control_txn(TxnOptions::default())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        manifest_ids.push(outcome.state_token().authority_manifest_id().to_owned());
    }

    (fixture, catalog.id, manifest_ids)
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn control_writer_chronology_preserves_recent_proof_across_budget_and_truncation() {
    use crate::state_store::ControlMvpPaths;

    let (mut fixture, catalog_id, manifest_ids) = long_control_history().await;
    fixture.principal("p", PrincipalKind::User, true).await;
    for (id, target, stamp) in [
        ("old", "name", OLD + 3_000),
        ("recent", "name", OLD + 263_000),
        ("old-direct", catalog_id.as_str(), OLD + 3_000),
        ("recent-direct", catalog_id.as_str(), OLD + 263_000),
    ] {
        fixture
            .grant(id, grant(id, target, Type::Catalog, "SELECT", stamp), stamp)
            .await;
    }
    for boundary in [
        "chronology_budget_exhausted",
        "retained_control_history_incomplete",
    ] {
        let report = fixture
            .report(PlanOptions {
                authority: CatalogAuthorityKind::ControlV1,
                ..options()
            })
            .await;
        let [recent] = report.plan.history_derived_mappings.as_slice() else {
            panic!("recent proof should survive {boundary}");
        };
        assert_eq!(recent.pre_state.legacy_grant.grant_id, "recent");
        assert_eq!(recent.target.id, catalog_id);
        let Proof::RetainedCatalogHistory { revisions, .. } = &recent.proof else {
            panic!("expected a scoped chronology proof");
        };
        assert_eq!(
            revisions.iter().map(|rev| &rev.id).collect::<Vec<_>>(),
            [&manifest_ids[129], &manifest_ids[128]]
        );
        assert!(finding(&report, boundary, Some("old")));
        assert!(finding(
            &report,
            "direct_id_admission_unproven",
            Some("old-direct")
        ));
        let [direct] = report.plan.direct_immutable_id_grants.as_slice() else {
            panic!("recent direct proof should survive {boundary}");
        };
        assert_eq!(direct.pre_state.legacy_grant.grant_id, "recent-direct");
        assert_eq!(direct.target.id, catalog_id);
        assert!(!finding(&report, boundary, None));
        assert_eq!(
            report.plan.pre_state.catalog_history_boundary,
            Some(boundary)
        );
        if boundary == "chronology_budget_exhausted" {
            fixture
                .delete(&ControlMvpPaths::new("catalog").manifest_object(&manifest_ids[119]))
                .await;
        }
    }
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn control_reports_unavailable_rows_before_ancestry_budget_exhaustion() {
    use crate::state_store::ControlMvpPaths;

    let (mut fixture, catalog_id, manifest_ids) = long_control_history().await;
    let path = ControlMvpPaths::new("catalog");
    let unreadable: Value = serde_json::from_slice(
        &fixture
            .writer()
            .get_raw(&path.manifest_object(&manifest_ids[128]))
            .await
            .unwrap(),
    )
    .unwrap();
    let tx_id = unreadable["payload"]["tx_refs"][0]["tx_id"]
        .as_str()
        .unwrap();
    fixture.delete(&path.tx_object(tx_id)).await;

    fixture.principal("p", PrincipalKind::User, true).await;
    for (id, stamp) in [
        ("old", OLD + 3_000),
        ("needs_rows", OLD + 259_500),
        ("older_base", OLD + 253_000),
        ("recent", OLD + 263_000),
    ] {
        fixture
            .grant(id, grant(id, "name", Type::Catalog, "SELECT", stamp), stamp)
            .await;
    }

    let report = fixture
        .report(PlanOptions {
            authority: CatalogAuthorityKind::ControlV1,
            ..options()
        })
        .await;
    assert!(finding(&report, "chronology_budget_exhausted", Some("old")));
    for id in ["needs_rows", "older_base"] {
        assert!(
            finding(&report, "retained_catalog_rows_unavailable", Some(id)),
            "{id}"
        );
    }
    let [recent] = report.plan.history_derived_mappings.as_slice() else {
        panic!("only the proof above the missing snapshot may map");
    };
    assert_eq!(recent.pre_state.legacy_grant.grant_id, "recent");
    assert_eq!(recent.target.id, catalog_id);
    let Proof::RetainedCatalogHistory { revisions, .. } = &recent.proof else {
        panic!("expected scoped retained history");
    };
    assert_eq!(
        revisions.iter().map(|rev| &rev.id).collect::<Vec<_>>(),
        [&manifest_ids[129], &manifest_ids[128]]
    );
    let output = serde_json::to_value(&report).unwrap();
    let pre = &output["plan"]["pre_state"];
    assert_eq!(
        pre["catalog_history_boundary"],
        "chronology_budget_exhausted"
    );
    assert_eq!(
        pre["catalog_history_chronology_boundary"]["reason"],
        "chronology_budget_exhausted"
    );
    assert_eq!(
        pre["catalog_history_chronology_boundary"]["last_authenticated_manifest"]["id"],
        manifest_ids[2]
    );
    assert_eq!(
        pre["catalog_history_rows_unavailable_at"]["id"],
        manifest_ids[128]
    );
}

#[cfg(feature = "test-utils")]
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn tenant_identity_grants_require_exact_retained_admission_but_use_current_lifecycle() {
    use crate::metastore::events::GrantIdentityCut;
    use crate::state_store::{ControlMvpPaths, principal_authority::IdentityMutation};

    let fixture = Fixture::default();
    let tenant =
        PrincipalIdentityStore::new(IdentityStorage::new(fixture.backend.clone(), "acme").unwrap())
            .unwrap();
    let (principal, older) = tenant
        .commit(
            IdentityMutation::Create {
                name: "user".into(),
                kind: PrincipalKind::User,
            },
            None,
        )
        .await
        .unwrap();
    let (_, current) = tenant
        .commit(
            IdentityMutation::ReviseMembership {
                principal_id: principal.principal_id.clone(),
                expected_revision: 0,
                group_ids: BTreeSet::new(),
            },
            None,
        )
        .await
        .unwrap();
    let scope = ControlPlaneScope::new("acme", "query-workspace", "metastore").unwrap();
    let writer = ScopedStorage::new_metastore_scoped(fixture.backend.clone(), &scope).unwrap();
    write_legacy_genesis(&writer).await;
    let old_cut = GrantIdentityCut {
        tenant_id: "acme".into(),
        identity_manifest_id: older.authority_manifest_id().into(),
        identity_sequence: older.logical_sequence(),
        membership_revision: 0,
    };
    let current_cut = GrantIdentityCut {
        identity_manifest_id: current.authority_manifest_id().into(),
        identity_sequence: current.logical_sequence(),
        membership_revision: 1,
        ..old_cut.clone()
    };
    let ledger = MetastoreLedger::new(writer).unwrap();
    let cases = [
        ("older", Some(old_cut.clone()), None),
        ("current", Some(current_cut.clone()), None),
        (
            "zero",
            Some(GrantIdentityCut {
                identity_sequence: 0,
                ..old_cut.clone()
            }),
            Some("grant_identity_cut_invalid"),
        ),
        (
            "future",
            Some(GrantIdentityCut {
                identity_sequence: current.logical_sequence() + 1,
                ..old_cut.clone()
            }),
            Some("grant_identity_cut_invalid"),
        ),
        (
            "off_branch",
            Some(GrantIdentityCut {
                identity_manifest_id: "not-in-ancestry".into(),
                ..old_cut.clone()
            }),
            Some("grant_identity_cut_not_in_ancestry"),
        ),
        (
            "wrong_sequence",
            Some(GrantIdentityCut {
                identity_sequence: current.logical_sequence(),
                ..old_cut.clone()
            }),
            Some("grant_identity_cut_not_in_ancestry"),
        ),
        (
            "foreign",
            Some(GrantIdentityCut {
                tenant_id: "other".into(),
                ..old_cut.clone()
            }),
            Some("grant_identity_cut_scope_mismatch"),
        ),
        (
            "wrong_revision",
            Some(GrantIdentityCut {
                membership_revision: 1,
                ..old_cut.clone()
            }),
            Some("grant_identity_membership_revision_mismatch"),
        ),
        (
            "wrong_grantee",
            Some(old_cut.clone()),
            Some("grant_principal_not_eligible_at_identity_cut"),
        ),
        ("no_pin", None, Some("grant_identity_cut_missing")),
        (
            "grafted",
            Some(old_cut),
            Some("grant_identity_cut_not_at_admission"),
        ),
    ];
    for (i, (id, pin, _)) in cases.iter().enumerate() {
        let row = GrantRecord {
            principal_id: if *id == "wrong_grantee" {
                "ghost".into()
            } else {
                principal.principal_id.clone()
            },
            identity_cut: pin.clone(),
            ..grant(
                id,
                "metastore",
                Type::Metastore,
                if matches!(*id, "older" | "current") {
                    "BROWSE"
                } else {
                    "MANAGE"
                },
                ADMISSION,
            )
        };
        ledger
            .append_event(&MetastoreEvent::new_scoped(
                &scope,
                *id,
                i as u64 + 1,
                MetastoreMutation::GrantUpserted(row),
            ))
            .await
            .unwrap();
    }
    let row = GrantRecord {
        principal_id: principal.principal_id.clone(),
        identity_cut: Some(current_cut),
        ..grant("grafted", "metastore", Type::Metastore, "MANAGE", ADMISSION)
    };
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "changed-pin",
            cases.len() as u64 + 1,
            MetastoreMutation::GrantUpserted(row),
        ))
        .await
        .unwrap();
    let (_, backend) = fixture.reader(None);
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope).unwrap();
    let first = plan(storage.clone(), options()).await.unwrap();
    for (id, _, reason) in &cases {
        if let Some(reason) = reason {
            assert!(finding(&first, reason, Some(id)), "{id}: {reason}");
        }
    }
    let impact = serde_json::to_value(&first.plan.impact).unwrap();
    assert!(
        impact["potential_removals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| {
                r["capability"] == "SELECT"
                    && r["object"]["object_id"] == "metastore"
                    && r["possible_legacy_rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|input| {
                            input["grant_id"] == "foreign"
                                && input["reason"] == "grant_identity_cut_scope_mismatch"
                        })
            })
    );
    assert!(
        impact["legacy_baseline_by_grant_id"]
            .get("foreign")
            .is_none()
    );
    assert!(first.plan.direct_immutable_id_grants.is_empty());
    for (id, expected) in [("older", &older), ("current", &current)] {
        assert!(finding(&first, "direct_id_kind_unsupported", Some(id)));
        let row = first
            .plan
            .unresolved_grants
            .iter()
            .find(|row| row.legacy_grant.grant_id == id)
            .unwrap();
        assert_eq!(
            row.identity_admission_manifest_sha256.as_deref(),
            Some(expected.manifest_witness().unwrap())
        );
    }
    tenant
        .commit(
            IdentityMutation::Disable {
                principal_id: principal.principal_id,
            },
            None,
        )
        .await
        .unwrap();
    let next = plan(storage, options()).await.unwrap();
    assert!(next.plan.direct_immutable_id_grants.is_empty());
    assert!(
        next.plan
            .inert_grants
            .iter()
            .any(|f| f.reason == "principal_inactive" && f.grant_id.as_deref() == Some("older"))
    );
    backend.assert_read_only();

    let identity_head = format!(
        "tenant=acme/identity/{}",
        ControlMvpPaths::new("principals").current_pointer()
    );
    // Let both HEAD reads of the initial pin agree. Change the version
    // before the final pin, not inside the initial pin's retry loop.
    let (_, drift) = fixture.reader(Some((identity_head, 2)));
    let storage = ScopedStorage::new_metastore_scoped(drift.clone(), &scope).unwrap();
    let error = plan(storage, options()).await.unwrap_err();
    assert!(matches!(error, CatalogError::CasFailed { .. }), "{error}");
    drift.assert_read_only();
}

/// `a~~b~1c` is the ID of schema `b.c` in catalog `a`, and also a possible name
/// of a namespace from before catalogs had IDs. A grant on it does not say which
/// one it meant, so the plan leaves it to an operator, whatever exists when.
#[tokio::test]
async fn a_grant_on_an_escaped_schema_id_is_left_for_manual_mapping() {
    const LITERAL: &str = "a~~b~1c";
    const OTHER: &str = "01952b8d-0000-7000-8000-000000000015";
    const DOTTED: &str = "01952b8d-0000-7000-8000-000000000016";
    let catalog = |id: &str, name: &str| CatalogRecord {
        id: id.into(),
        name: name.into(),
        description: None,
        created_at: OLD,
        updated_at: OLD,
        properties_json: None,
        storage_root: None,
        owner_principal_id: None,
    };
    let namespace = |id: &str, parent: Option<&str>, name: &str| NamespaceRecord {
        id: id.into(),
        catalog_id: parent.map(Into::into),
        name: name.into(),
        description: None,
        created_at: OLD,
        updated_at: OLD,
        properties_json: None,
        storage_root: None,
        owner_principal_id: None,
    };
    let catalogs = || vec![catalog(CAT, "default"), catalog(OTHER, "a")];
    // The namespace `name` has the ID SCHEMA and holds table X.
    let state = |name: Option<(Option<&str>, &str)>, dotted: bool| CatalogState {
        catalogs: catalogs(),
        namespaces: name
            .map(|(parent, name)| namespace(SCHEMA, parent, name))
            .into_iter()
            .chain(dotted.then(|| namespace(DOTTED, Some(OTHER), "b.c")))
            .collect(),
        tables: name.map(|_| table(X, "orders")).into_iter().collect(),
        ..CatalogState::empty()
    };
    let orders = format!("{LITERAL}.orders");
    let qualified = format!("default.{LITERAL}");
    let cases = [
        // The namespace alone at admission, and the schema later.
        (LITERAL, Type::Schema, Some(LITERAL), false, None),
        (orders.as_str(), Type::Table, Some(LITERAL), false, None),
        // Both, and the schema alone, at admission.
        (LITERAL, Type::Schema, Some(LITERAL), true, None),
        (LITERAL, Type::Schema, None, true, None),
        // Not an ID that Arco makes, but close enough to ask.
        ("x~~y", Type::Schema, Some("x~~y"), false, None),
        // A name with its catalog, and one without the separator, say what they mean.
        (&qualified, Type::Schema, Some(LITERAL), false, Some(SCHEMA)),
        ("x~y", Type::Schema, Some("x~y"), false, Some(SCHEMA)),
        ("x~y.orders", Type::Table, Some("x~y"), false, Some(X)),
    ];
    for (target, kind, name, dotted, expected) in cases {
        let what = format!("{target} with {name:?} and dotted={dotted}");
        let mut fixture = Fixture::default();
        fixture
            .legacy_state(1, OLD, &state(name.map(|name| (None, name)), dotted))
            .await;
        fixture
            .legacy_state(2, REUSE, &state(name.map(|name| (Some(CAT), name)), true))
            .await;
        fixture.principal("p", PrincipalKind::User, true).await;
        let row = grant("g", target, kind, "MANAGE", ADMISSION);
        fixture.grant("admit", row.clone(), ADMISSION).await;

        let report = fixture.report(options()).await;
        let mapped: Vec<_> = report
            .plan
            .history_derived_mappings
            .iter()
            .map(|mapping| mapping.target.id.as_str())
            .collect();
        assert_eq!(mapped, Vec::from_iter(expected), "{what}");
        let asked = finding(&report, "ambiguous_historical_name", Some("g"));
        assert_eq!(
            asked,
            expected.is_none(),
            "{what}: {:?}",
            report.plan.blockers
        );
        if expected.is_none() {
            let impact = serde_json::to_value(&report.plan.impact).unwrap();
            let baseline = &impact["legacy_baseline_by_grant_id"]["g"]["kind"];
            // The namespace has a catalog by now, so only the schema has this name.
            let modeled = if target == LITERAL {
                "ambiguous"
            } else {
                "missing"
            };
            assert_eq!(baseline, modeled, "{what}");
            // The operator can name either schema.
            let chosen = if kind == Type::Table { X } else { DOTTED };
            let approvals = Some(approval(&row, "admit", chosen, "ws"));
            let report = fixture
                .report(PlanOptions {
                    approvals,
                    ..options()
                })
                .await;
            let [mapping] = report.plan.operator_approved_mappings.as_slice() else {
                panic!("{what}: expected the approved mapping")
            };
            assert_eq!(mapping.target.id, chosen, "{what}");
        }
    }
}

#[tokio::test]
async fn ambiguous_legacy_baseline_is_reported_even_when_retained_mapping_is_proven() {
    const Z: &str = "01952b8d-0000-7000-8000-000000000014";
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .legacy(
            2,
            REUSE,
            vec![table(X, "renamed"), table(Y, "name"), table(Z, "name")],
            false,
        )
        .await;
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
        .grant(
            "admit",
            grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
            ADMISSION,
        )
        .await;
    let report = fixture.report(options()).await;
    assert_eq!(report.plan.history_derived_mappings[0].target.id, X);
    assert!(finding(
        &report,
        "legacy_baseline_target_ambiguous",
        Some("g")
    ));
    assert!(report.has_blockers());
    let impact = serde_json::to_value(report.plan.impact).unwrap();
    assert_eq!(impact["status"], "incomplete");
    assert_eq!(
        impact["legacy_baseline_by_grant_id"]["g"]["kind"],
        "ambiguous"
    );
}

#[tokio::test]
async fn legacy_ledger_owner_is_not_used_as_typed_catalog_owner() {
    use crate::metastore::events::CatalogObjectRecord;
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
        .event(
            "legacy-owner",
            MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
                object_id: CAT.into(),
                qualified_name: "c".into(),
                object_type: "CATALOG".into(),
                owner: "p".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: ADMISSION,
                properties: BTreeMap::new(),
            }),
            ADMISSION,
        )
        .await;
    let output = serde_json::to_value(fixture.report(options()).await).unwrap();
    let changes = output["plan"]["impact"]["removals"].as_array().unwrap();
    assert!(changes.iter().any(|row| {
        row["object"]["object_id"] == CAT
            && row["capability"] == "MANAGE"
            && row["legacy_owner_of_record"] == true
            && row["release2_owned_chain_elements"] == json!([])
            && row["legacy_matching_grant_ids"] == json!([])
    }));
}

#[tokio::test]
async fn synthetic_typed_metastore_is_unowned_even_with_a_legacy_root_owner() {
    use crate::metastore::events::CatalogObjectRecord;
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture.principal("p", PrincipalKind::User, true).await;
    fixture
        .event(
            "legacy-root-owner",
            MetastoreMutation::CatalogObjectUpserted(CatalogObjectRecord {
                object_id: "ws".into(),
                qualified_name: "ws".into(),
                object_type: "metastore".into(),
                owner: "p".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: ADMISSION,
                properties: BTreeMap::new(),
            }),
            ADMISSION,
        )
        .await;
    let output = serde_json::to_value(fixture.report(options()).await).unwrap();
    let impact = &output["plan"]["impact"];
    assert!(impact["removals"].as_array().unwrap().iter().any(|row| {
        row["object"]["object_id"] == "ws"
            && row["capability"] == "MANAGE"
            && row["legacy_owner_of_record"] == true
            && row["release2_owned_chain_elements"] == json!([])
            && row["legacy_matching_grant_ids"] == json!([])
    }));
    assert_eq!(impact["additions"], json!([]));
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Exercise all three owned ledger records on one cut.
async fn populated_storage_owners_hold_typed_manage_but_need_explicit_storage_privileges() {
    use crate::metastore::events::{
        ExternalLocationRecord, ManagedRootRecord, StorageCredentialRecord,
    };
    let mut fixture = Fixture::default();
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture.principal("p", PrincipalKind::User, true).await;
    for (id, mutation) in [
        (
            "credential",
            MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                credential_id: "credential".into(),
                name: "credential".into(),
                cloud: "aws".into(),
                owner: "p".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: ADMISSION,
                properties: BTreeMap::new(),
                secret_material_ref: None,
                encrypted_payload: None,
            }),
        ),
        (
            "location",
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: "location".into(),
                name: "location".into(),
                url: "s3://bucket/location".into(),
                credential_id: "credential".into(),
                owner: "p".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: ADMISSION,
                properties: BTreeMap::new(),
            }),
        ),
        (
            "root",
            MetastoreMutation::ManagedRootUpserted(ManagedRootRecord {
                root_id: "root".into(),
                name: "root".into(),
                workspace_id: "ws".into(),
                url: "s3://bucket/root".into(),
                owner: "p".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: ADMISSION,
                properties: BTreeMap::new(),
            }),
        ),
    ] {
        fixture.event(id, mutation, ADMISSION).await;
    }
    fixture
        .grant(
            "explicit",
            grant(
                "explicit",
                "location",
                Type::ExternalLocation,
                "READ_FILES",
                ADMISSION,
            ),
            ADMISSION,
        )
        .await;
    let output = serde_json::to_value(fixture.report(options()).await).unwrap();
    let impact = &output["plan"]["impact"];
    assert_eq!(impact["status"], "complete");
    let removed = impact["removals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            assert_eq!(r["legacy_owner_of_record"], true);
            assert_eq!(
                r["release2_owned_chain_elements"],
                json!([r["object"].clone()])
            );
            (
                r["object"]["object_id"].as_str().unwrap(),
                r["capability"].as_str().unwrap(),
            )
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        removed,
        BTreeSet::from([
            ("location", "WRITE_FILES"),
            ("location", "CREDENTIAL_MINT"),
            ("root", "READ_FILES"),
            ("root", "WRITE_FILES"),
            ("root", "CREDENTIAL_MINT"),
        ])
    );
    let additions = impact["additions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["object"]["object_type"] != "METASTORE")
        .collect::<Vec<_>>();
    let [only] = additions.as_slice() else {
        panic!("unexpected additions: {additions:?}")
    };
    assert_eq!(only["object"]["object_id"], "credential");
    assert_eq!(only["capability"], "MANAGE");
    assert_eq!(only["legacy_owner_of_record"], false);
    assert_eq!(
        only["release2_owned_chain_elements"],
        json!([only["object"].clone()])
    );
}
