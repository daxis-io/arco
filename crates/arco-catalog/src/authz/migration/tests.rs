#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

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

    fn reader(&self, drift: Option<String>) -> (ScopedStorage, Arc<ReadOnly>) {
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
        let storage = self.writer();
        let manifest_id = format_manifest_id(seq);
        let path = CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &manifest_id);
        let pointer_path = history::pointer_path(CatalogAuthorityKind::Legacy);
        let parent = if seq > 1 {
            let id = format_manifest_id(seq - 1);
            let path = CatalogPaths::domain_manifest_snapshot(CatalogDomain::Catalog, &id);
            let bytes = storage.get_raw(&path).await.unwrap();
            Some((path, compute_manifest_hash(&bytes)))
        } else {
            None
        };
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
        let snapshot_path = format!("state/catalog/v{seq}/");
        let snapshot = write_catalog_snapshot_in_dir(&storage, seq, &snapshot_path, &state, None)
            .await
            .unwrap();
        let at = DateTime::from_timestamp_millis(at_ms).unwrap();
        let manifest = CatalogDomainManifest {
            manifest_id: manifest_id.clone(),
            snapshot_version: seq,
            snapshot_path,
            snapshot: Some(snapshot),
            previous_manifest_path: parent.clone().map(|(path, _)| path),
            parent_hash: parent.map(|(_, hash)| hash),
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
    drift: Option<String>,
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
            if self.drift.as_deref() == Some(path)
                && self.probes.fetch_add(1, Ordering::Relaxed) > 0
            {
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
    fixture.legacy(1, OLD, vec![table(X, "name")], false).await;
    fixture
        .legacy(2, RENAME, vec![table(X, "renamed")], false)
        .await;
    fixture
        .legacy(3, REUSE, vec![table(X, "renamed"), table(Y, "name")], false)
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
    assert_eq!(first.plan_id, deterministic_hash(&first.plan).unwrap());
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
    assert!(finding(&report, "incomplete_catalog_history", Some("g")));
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
    fixture.delete("ledger/metastore/g1.json").await;
    let plan = fixture.report(options()).await;
    assert!(finding(&plan, "incomplete_metastore_history", None));
    assert!(finding(&plan, "effective_admission_unproven", Some("g2")));
    assert!(plan.plan.history_derived_mappings.is_empty());
    assert!(plan.plan.impact.is_none());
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
    let (storage, backend) = fixture.reader(Some(path));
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
    assert!(report.plan.pre_state.catalog_head.is_some());
    let state = history::read(&storage, CatalogAuthorityKind::ControlV1, None)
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
    assert!(finding(&report, "incomplete_catalog_history", Some("g")));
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
    let impact = serde_json::to_value(report.plan.impact).unwrap();
    assert!(impact["removals"].as_array().unwrap().iter().any(|row| {
        row["principal_id"] == principal.principal_id
            && row["capability"] == "MANAGE"
            && row["reason"] == "unbound_principal"
    }));
}
