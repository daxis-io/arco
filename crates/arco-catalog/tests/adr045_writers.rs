//! ADR-045 phase P2 writer behavior on the legacy catalog writer: owners after
//! the format-capability marker, bound idempotency markers, the principal
//! actor, and the `would_deny` of a create without a principal.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]

use std::sync::Arc;

use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::authz::ownership::OWNERLESS_CREATE_REASON;
use arco_catalog::idempotency::{CatalogIdempotencyMarker, CatalogOperation};
use arco_catalog::write_options::{DecisionSink, WriteOptions};
use arco_catalog::{
    CatalogError, CatalogReader, CatalogWriter, RegisterTableInSchemaRequest, Tier1Compactor,
};
use arco_core::audit::{DecisionAuditKind, DurableAuditSink};
use arco_core::storage::MemoryBackend;
use arco_core::{AuthorityScope, ControlPlaneScope, ScopedStorage};

const TENANT: &str = "acme";
const WORKSPACE: &str = "production";
const KEY_A: &str = "0190d2a0-0000-7000-8000-0000000000c1";
const KEY_B: &str = "0190d2a0-0000-7000-8000-0000000000c2";
const KEY_C: &str = "0190d2a0-0000-7000-8000-0000000000c3";

struct Fixture {
    backend: Arc<MemoryBackend>,
    storage: ScopedStorage,
    writer: CatalogWriter,
}

async fn fixture() -> Fixture {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("storage");
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor);
    writer.initialize().await.expect("initialize");
    Fixture {
        backend,
        storage,
        writer,
    }
}

async fn publish_marker(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(
        &AuthorityScope::workspace(TENANT, WORKSPACE).expect("scope"),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    // The marker as the offline cutover tooling stores it; the marker writer
    // itself is compiled only with the `format-marker-admin` feature.
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker).expect("encode").into(),
            arco_core::storage::WritePrecondition::DoesNotExist,
        )
        .await
        .expect("publish marker");
}

fn as_(principal: &str, key: &str) -> WriteOptions {
    WriteOptions::default()
        .with_idempotency_key(key)
        .with_caller(CatalogCaller::new(
            principal,
            ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).expect("scope"),
            None,
        ))
}

fn table(name: &str) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.into(),
        description: None,
        location: None,
        format: None,
        table_type: None,
        properties: None,
        columns: Vec::new(),
    }
}

async fn idempotency_marker(
    storage: &ScopedStorage,
    operation: CatalogOperation,
    key: &str,
) -> serde_json::Value {
    let path =
        CatalogIdempotencyMarker::storage_path(operation, &CatalogIdempotencyMarker::hash_key(key));
    serde_json::from_slice(&storage.get_raw(&path).await.expect("marker")).expect("marker json")
}

/// Every `catalog.ddl` ledger event, as JSON.
async fn catalog_events(storage: &ScopedStorage) -> Vec<serde_json::Value> {
    let mut events = Vec::new();
    for path in storage.list("ledger/catalog/").await.expect("list ledger") {
        let path = path.as_str().to_string();
        if std::path::Path::new(&path)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
        {
            events.push(
                serde_json::from_slice(&storage.get_raw(&path).await.expect("event"))
                    .expect("event json"),
            );
        }
    }
    events
}

/// Contract items 2 and 3 on the legacy writer: after the marker each create
/// records its owner in the one ledger event that creates the object, under
/// the same lock hold, and the owner reaches the published snapshot.
#[tokio::test]
async fn after_the_marker_legacy_creates_record_their_owner_atomically() {
    let Fixture {
        storage, writer, ..
    } = fixture().await;
    publish_marker(&storage).await;

    let catalog = writer
        .create_catalog_with_metadata("sales", None, None, None, as_("alice", KEY_A))
        .await
        .expect("create catalog");
    let schema = writer
        .create_schema_with_metadata("sales", "raw", None, None, None, as_("alice", KEY_B))
        .await
        .expect("create schema");
    let created = writer
        .register_table_in_schema("sales", "raw", table("events"), as_("bob", KEY_C))
        .await
        .expect("register table");
    assert_eq!(catalog.owner_principal_id.as_deref(), Some("alice"));
    assert_eq!(schema.owner_principal_id.as_deref(), Some("alice"));
    assert_eq!(created.owner_principal_id.as_deref(), Some("bob"));

    let reader = CatalogReader::new(storage.clone());
    assert_eq!(
        reader
            .get_catalog("sales")
            .await
            .expect("read")
            .expect("catalog")
            .owner_principal_id
            .as_deref(),
        Some("alice")
    );
    assert_eq!(
        reader
            .get_table_in_schema("sales", "raw", "events")
            .await
            .expect("read")
            .expect("table")
            .owner_principal_id
            .as_deref(),
        Some("bob")
    );

    // The owner rides inside the record of the single event that creates the
    // object, and that event's source is the principal.
    let events = catalog_events(&storage).await;
    let owned: Vec<_> = events
        .iter()
        .filter_map(|event| {
            let payload = &event["payload"];
            let record = payload
                .get("catalog")
                .or_else(|| payload.get("namespace"))
                .or_else(|| payload.get("table"))?;
            Some((
                record["owner_principal_id"].as_str()?.to_string(),
                event["source"].as_str()?.to_string(),
            ))
        })
        .collect();
    assert_eq!(
        owned,
        [
            ("alice".to_string(), "alice".to_string()),
            ("alice".to_string(), "alice".to_string()),
            ("bob".to_string(), "bob".to_string()),
        ]
    );

    // The idempotency marker is bound to its caller.
    let marker = idempotency_marker(&storage, CatalogOperation::CreateCatalog, KEY_A).await;
    assert_eq!(marker["binding"]["principalId"], "alice");
    assert_eq!(marker["binding"]["operationFamily"], "create_catalog");
}

/// Contract item 2 on the legacy writer: a caller before the marker writes no
/// owner and no binding, and its retries replay as before.
#[tokio::test]
async fn before_the_marker_legacy_creates_write_only_old_formats() {
    let Fixture {
        storage, writer, ..
    } = fixture().await;
    let catalog = writer
        .create_catalog_with_metadata("sales", None, None, None, as_("alice", KEY_A))
        .await
        .expect("create catalog");
    assert_eq!(catalog.owner_principal_id, None);
    let marker = idempotency_marker(&storage, CatalogOperation::CreateCatalog, KEY_A).await;
    assert!(marker.get("binding").is_none());
    for event in catalog_events(&storage).await {
        assert!(
            event["payload"]["catalog"]
                .get("owner_principal_id")
                .is_none()
        );
    }
    let replay = writer
        .create_catalog_with_metadata("sales", None, None, None, as_("bob", KEY_A))
        .await
        .expect("an unbound marker replays as before");
    assert_eq!(replay.id, catalog.id);
}

/// Contract item 4 on the legacy writer.
#[tokio::test]
async fn a_legacy_replay_by_a_different_principal_is_an_idempotency_conflict() {
    let Fixture {
        storage, writer, ..
    } = fixture().await;
    publish_marker(&storage).await;
    let created = writer
        .create_catalog_with_metadata("sales", None, None, None, as_("alice", KEY_A))
        .await
        .expect("create catalog");
    let replay = writer
        .create_catalog_with_metadata("sales", None, None, None, as_("alice", KEY_A))
        .await
        .expect("same principal replays");
    assert_eq!(replay.id, created.id);

    let body_conflict = writer
        .create_catalog_with_metadata("other", None, None, None, as_("alice", KEY_A))
        .await
        .expect_err("different body");
    for options in [
        as_("bob", KEY_A),
        WriteOptions::default().with_idempotency_key(KEY_A),
    ] {
        let error = writer
            .create_catalog_with_metadata("sales", None, None, None, options)
            .await
            .expect_err("binding mismatch");
        assert!(
            matches!(
                error,
                CatalogError::RequestFailed {
                    http_status: 409,
                    ..
                }
            ),
            "{error:?}"
        );
        // The same response as a reused key with another body: a mismatch
        // never discloses that the original request committed.
        assert_eq!(error.to_string(), body_conflict.to_string());
    }
}

/// A create without a principal stays unowned after the marker and records a
/// best-effort `would_deny`.
#[tokio::test]
async fn a_legacy_create_without_a_principal_stays_unowned_and_records_would_deny() {
    let Fixture {
        backend,
        storage,
        writer,
    } = fixture().await;
    publish_marker(&storage).await;
    let sink = Arc::new(DurableAuditSink::new(backend));
    let catalog = writer
        .create_catalog_with_metadata(
            "sales",
            None,
            None,
            None,
            WriteOptions::default()
                .with_actor("api:acme")
                .with_decision_sink(DecisionSink::new(sink.clone())),
        )
        .await
        .expect("create catalog");
    assert_eq!(catalog.owner_principal_id, None);
    assert!(
        catalog_events(&storage)
            .await
            .iter()
            .all(|event| event["source"] == "api:acme"),
        "without a principal the supplied actor stays"
    );
    sink.flush_best_effort().await;
    let decisions = sink
        .read_records(&AuthorityScope::workspace(TENANT, WORKSPACE).expect("scope"))
        .await
        .expect("decisions");
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].kind(), &DecisionAuditKind::WouldDeny);
    assert_eq!(decisions[0].fields().reason, OWNERLESS_CREATE_REASON);
    assert_eq!(decisions[0].fields().operation, "create_catalog");
    assert_eq!(
        decisions[0].fields().securable,
        format!("CATALOG:{}", catalog.id)
    );
}

async fn would_denies(sink: &DurableAuditSink) -> Vec<(String, String)> {
    sink.flush_best_effort().await;
    sink.read_records(&AuthorityScope::workspace(TENANT, WORKSPACE).expect("scope"))
        .await
        .expect("decisions")
        .into_iter()
        .filter(|record| record.kind() == &DecisionAuditKind::WouldDeny)
        .map(|record| {
            (
                record.fields().operation.clone(),
                record.fields().securable.clone(),
            )
        })
        .collect()
}

/// Writer commit review, blocker 1: legacy transaction creates record the
/// caller's ownership after the marker, and an anonymous transaction create
/// stays unowned and records `would_deny`.
#[tokio::test]
async fn transaction_creates_record_owners_and_anonymous_would_deny() {
    let Fixture {
        backend,
        storage,
        writer,
    } = fixture().await;
    publish_marker(&storage).await;
    let sink = Arc::new(DurableAuditSink::new(backend));

    writer
        .create_catalog_transaction("owned_tx", None, as_("alice", KEY_A))
        .await
        .expect("owned transaction create");
    writer
        .create_catalog_transaction(
            "anon_tx",
            None,
            WriteOptions::default()
                .with_actor("api:acme")
                .with_decision_sink(DecisionSink::new(sink.clone())),
        )
        .await
        .expect("anonymous transaction create");

    let reader = CatalogReader::new(storage.clone());
    let owned = reader
        .get_catalog("owned_tx")
        .await
        .expect("read")
        .expect("catalog");
    assert_eq!(owned.owner_principal_id.as_deref(), Some("alice"));
    let anonymous = reader
        .get_catalog("anon_tx")
        .await
        .expect("read")
        .expect("catalog");
    assert_eq!(anonymous.owner_principal_id, None);
    assert_eq!(
        would_denies(&sink).await,
        [(
            "create_catalog".to_string(),
            format!("CATALOG:{}", anonymous.id)
        )]
    );
    let sources: Vec<_> = catalog_events(&storage)
        .await
        .into_iter()
        .filter_map(|event| {
            Some((
                event["payload"]["catalog"]["name"].as_str()?.to_string(),
                event["source"].as_str()?.to_string(),
            ))
        })
        .collect();
    assert!(sources.contains(&("owned_tx".to_string(), "alice".to_string())));
    assert!(sources.contains(&("anon_tx".to_string(), "api:acme".to_string())));
}

/// Writer commit review, blocker 3: the implicit `default` catalog of a fresh
/// scope is created for the caller of the native namespace create: owned by
/// it after the marker, and recorded as `would_deny` when anonymous.
#[tokio::test]
async fn the_implicit_default_catalog_is_bootstrapped_for_the_caller() {
    for principal in [Some("alice"), None] {
        let Fixture {
            backend, storage, ..
        } = fixture().await;
        publish_marker(&storage).await;
        let sink = Arc::new(DurableAuditSink::new(backend));
        let authority = arco_catalog::CatalogAuthority::legacy(
            storage.clone(),
            Arc::new(Tier1Compactor::new(storage.clone())),
        )
        .await
        .expect("authority");
        let options =
            principal.map_or_else(WriteOptions::default, |principal| as_(principal, KEY_B));
        authority
            .create_native_namespace(
                "fresh",
                None,
                options.with_decision_sink(DecisionSink::new(sink.clone())),
            )
            .await
            .expect("namespace");
        let reader = CatalogReader::new(storage.clone());
        let default = reader
            .get_catalog("default")
            .await
            .expect("read")
            .expect("default");
        assert_eq!(default.owner_principal_id.as_deref(), principal);
        let decisions = would_denies(&sink).await;
        if principal.is_some() {
            assert!(decisions.is_empty(), "{decisions:?}");
        } else {
            assert!(
                decisions.contains(&(
                    "create_catalog".to_string(),
                    format!("CATALOG:{}", default.id)
                )),
                "{decisions:?}"
            );
            assert!(
                decisions
                    .iter()
                    .any(|(operation, _)| operation == "create_schema"),
                "{decisions:?}"
            );
        }
    }
}
