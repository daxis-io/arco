//! Tests for the native metastore replay and projection kernel.

#![allow(clippy::expect_used)]
// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::needless_collect, clippy::needless_pass_by_value)]

#[path = "../../arco-core/tests/support/spy_backend.rs"]
mod spy_backend;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arco_catalog::metastore::events::{
    ExternalLocationRecord, GrantRecord, LifecycleState, ManagedRootRecord, MetastoreEvent,
    MetastoreMutation, PrincipalKind, PrincipalRecord, StorageCredentialRecord,
    WorkspaceBindingRecord,
};
use arco_catalog::metastore::ledger::{
    MAX_AUTOMATIC_SETTLE_SLOTS, MetastoreLedger, MetastoreLedgerHeadStatus,
    MetastoreLedgerRepairAction, MetastoreLedgerRepairKind, MetastoreLedgerSlotState,
    MetastoreLedgerWatermark,
};
use arco_catalog::metastore::projections::{
    METASTORE_OBJECTS_PROJECTION, ProjectionRegistry, ProjectionSet, STORAGE_GOVERNANCE_PROJECTION,
    build_projection_set, write_metastore_objects,
};
use arco_catalog::metastore::publish::{
    MetastoreProjectionPublication, PointerPublishResult, PublishedProjectionSet,
    PublishedStorageGovernanceCache, complete_pointer_publication,
    load_published_storage_governance, load_published_storage_governance_if_configured,
    publish_current_metastore_projection, publish_metastore_projection_set,
};
use arco_catalog::metastore::replay::replay_events;
use arco_catalog::{CatalogError, Result};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, ScopedStorage};
use async_trait::async_trait;
use bytes::Bytes;
use spy_backend::{SpyBackend, SpyOp};

#[test]
fn metastore_replay_is_deterministic_and_indexes_names_by_stable_id() {
    let events = sample_events();
    let mut reversed = events.clone();
    reversed.reverse();

    let state = replay_events(events.iter()).expect("replay should succeed");
    let reversed_state = replay_events(reversed.iter()).expect("replay should sort by sequence");

    assert_eq!(
        state.deterministic_digest(),
        reversed_state.deterministic_digest()
    );
    assert_eq!(
        state
            .principal_id_by_name("alice@example.com")
            .expect("principal name index"),
        "principal_01"
    );
    assert_eq!(state.principals.len(), 1);
    assert_eq!(state.grants.len(), 1);
    assert_eq!(state.storage_credentials.len(), 1);
}

#[test]
fn projection_registry_allowlists_only_current_kernel_projection() {
    let registry = ProjectionRegistry::default();

    assert!(registry.contains(METASTORE_OBJECTS_PROJECTION));
    assert!(registry.contains(STORAGE_GOVERNANCE_PROJECTION));
    assert!(!registry.contains("volumes.parquet"));
    assert!(!registry.contains("functions.parquet"));
    assert!(!registry.contains("registered_models.parquet"));
    assert!(!registry.contains("governance_attachments.parquet"));
    assert_eq!(
        registry.enabled_files(),
        vec![METASTORE_OBJECTS_PROJECTION, STORAGE_GOVERNANCE_PROJECTION]
    );
}

#[test]
fn projections_include_schema_version_watermark_and_redact_secrets() {
    let state = replay_events(sample_events().iter()).expect("replay should succeed");
    let registry = ProjectionRegistry::default();

    let set =
        build_projection_set(&state, &registry, "event_003").expect("projection set should build");
    let file = set
        .file(METASTORE_OBJECTS_PROJECTION)
        .expect("metastore object projection should be present");

    assert_eq!(file.schema_version, 2);
    assert_eq!(file.ledger_watermark, "event_003");
    assert_eq!(file.rows.len(), 3);
    assert!(file.rows.iter().any(|row| row.object_id == "cred_01"));
    assert!(file.rows.iter().all(|row| row.properties_json.is_none()));

    let schema_fields = file.schema_field_names();
    assert!(schema_fields.contains(&"schema_version"));
    assert!(schema_fields.contains(&"ledger_watermark"));
    assert!(!schema_fields.contains(&"secret_material_ref"));
    assert!(!schema_fields.contains(&"encrypted_payload"));

    let serialized_rows = serde_json::to_string(&file.rows).expect("rows should serialize");
    assert!(!serialized_rows.contains("secret://"));
    assert!(!serialized_rows.contains("encrypted-secret"));
    assert!(!serialized_rows.contains("secret-token"));
}

#[test]
fn storage_governance_replays_typed_authoritative_state() {
    let state = replay_events(storage_governance_events().iter()).expect("replay should succeed");

    assert_eq!(state.storage_credentials.len(), 1);
    assert_eq!(state.external_locations.len(), 1);
    assert_eq!(state.managed_roots.len(), 1);
    assert_eq!(state.workspace_bindings.len(), 1);
    assert_eq!(state.ledger_watermark.as_deref(), Some("event_004"));

    let location = state
        .external_locations
        .get("loc_orders")
        .expect("external location");
    assert_eq!(location.url, "gs://bucket/warehouse/orders/");
    assert_eq!(location.credential_id, "cred_01");

    let root = state.managed_roots.get("root_main").expect("managed root");
    assert_eq!(root.workspace_id, "workspace1");
    assert_eq!(root.url, "gs://bucket/managed/");
}

#[test]
fn storage_governance_projection_is_safe_redacted_and_parquet_serializable() -> Result<()> {
    let state = replay_events(storage_governance_events().iter()).expect("replay should succeed");
    let registry = ProjectionRegistry::default();

    let set = build_projection_set(&state, &registry, "event_004")?;
    let file = set
        .file(STORAGE_GOVERNANCE_PROJECTION)
        .expect("storage governance projection should be present");

    assert_eq!(file.schema_version, 1);
    assert_eq!(file.ledger_watermark, "event_004");
    assert_eq!(file.rows.len(), 4);
    assert!(file.rows.iter().all(|row| row.properties_json.is_none()));

    let schema_fields = file.schema_field_names();
    assert!(schema_fields.contains(&"schema_version"));
    assert!(schema_fields.contains(&"ledger_watermark"));
    assert!(schema_fields.contains(&"object_id"));
    assert!(schema_fields.contains(&"object_type"));
    assert!(schema_fields.contains(&"url"));
    assert!(!schema_fields.contains(&"secret_material_ref"));
    assert!(!schema_fields.contains(&"encrypted_payload"));

    let serialized_rows = serde_json::to_string(&file.rows).expect("rows should serialize");
    assert!(serialized_rows.contains("external_location"));
    assert!(serialized_rows.contains("managed_root"));
    assert!(serialized_rows.contains("workspace_binding"));
    assert!(!serialized_rows.contains("secret://"));
    assert!(!serialized_rows.contains("encrypted-secret"));
    assert!(!serialized_rows.contains("secret-token"));

    let _parquet = file.write_parquet()?;
    Ok(())
}

#[test]
fn storage_governance_pointer_publication_is_all_or_nothing() {
    let previous = PublishedProjectionSet::new(
        "manifest_old",
        "event_001",
        build_projection_set(
            &replay_events(sample_events().iter()).expect("sample replay"),
            &ProjectionRegistry::new([METASTORE_OBJECTS_PROJECTION]),
            "event_001",
        )
        .expect("previous projection"),
    );
    let candidate = PublishedProjectionSet::new(
        "manifest_new",
        "event_004",
        build_projection_set(
            &replay_events(storage_governance_events().iter()).expect("storage replay"),
            &ProjectionRegistry::default(),
            "event_004",
        )
        .expect("candidate projection"),
    );

    let failed = complete_pointer_publication(
        previous.clone(),
        candidate.clone(),
        PointerPublishResult::CasFailed,
    );
    let published =
        complete_pointer_publication(previous, candidate, PointerPublishResult::Published);

    assert!(
        failed
            .projections
            .file(STORAGE_GOVERNANCE_PROJECTION)
            .is_none()
    );
    assert!(
        published
            .projections
            .file(STORAGE_GOVERNANCE_PROJECTION)
            .is_some()
    );
}

#[tokio::test]
async fn metastore_ledger_persists_storage_governance_events_and_replays_state() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage)?;

    for event in scoped_storage_governance_events(&test_scope()) {
        ledger.append_event(&event).await?;
    }

    let events = ledger.load_events().await?;
    assert_eq!(events.len(), 4);

    let state = ledger.replay().await?;
    assert_eq!(state.storage_credentials.len(), 1);
    assert_eq!(state.external_locations.len(), 1);
    assert_eq!(state.managed_roots.len(), 1);
    assert_eq!(state.workspace_bindings.len(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metastore_ledger_replay_request_cost() -> Result<()> {
    use std::io::Write as _;
    use tokio::time::Instant;

    const DELAY: Duration = Duration::from_millis(22);
    for count in [10_u32, 100, 1000] {
        let backend =
            Arc::new(SpyBackend::new(Arc::new(MemoryBackend::new())).with_read_latency(DELAY));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let scope = test_scope();
        let expected: Vec<_> = (1..=count)
            .map(|index| {
                let id = format!("event_{index:04}");
                scoped_storage_credential_event(&scope, &id, u64::from(index), &id)
            })
            .collect();
        let mut expected_bytes = 0;
        for event in expected.iter().rev() {
            let bytes = serde_json::to_vec_pretty(event).expect("serialize event");
            expected_bytes += bytes.len();
            storage
                .put_raw(
                    &format!("ledger/metastore/{}.json", event.event_id),
                    Bytes::from(bytes),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
        }
        backend.clear_ops();

        let ledger = MetastoreLedger::new(storage)?;
        // Align the paused clock with a timer tick before timing the replay.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let started = Instant::now();
        let events = ledger.load_events().await?;
        let elapsed = started.elapsed();
        let ops = backend.ops();
        let lists = ops
            .iter()
            .filter(|op| matches!(op, SpyOp::List { .. }))
            .count();
        let gets: BTreeMap<_, _> = ops
            .iter()
            .filter_map(|op| match op {
                SpyOp::Get { path, byte_len } => Some((path, byte_len)),
                _ => None,
            })
            .collect();
        let bytes: usize = gets.values().copied().sum();
        let peak = backend.peak_reads_in_flight();

        // Write directly to stdout so the regular CI test step retains the measurement.
        writeln!(
            std::io::stdout().lock(),
            "ledger replay E={count}: LIST={lists}, GET={}, GET bytes={bytes}, peak={peak}, elapsed={elapsed:?} (paused)",
            gets.len()
        )
        .expect("write cost measurement");
        assert_eq!(lists, 1);
        assert_eq!(gets.len(), count as usize);
        assert_eq!(ops.len(), 1 + gets.len());
        assert_eq!(bytes, expected_bytes);
        assert_eq!(events, expected);
        assert_eq!(peak, (count as usize).min(16));
        assert_eq!(elapsed, DELAY * (1 + count.div_ceil(16)));
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metastore_ledger_load_preserves_order_with_a_slow_first_get() -> Result<()> {
    let backend = Arc::new(SpyBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let scope = test_scope();
    let expected = [
        scoped_storage_credential_event(&scope, "event_001", 1, "cred_01"),
        scoped_storage_credential_event(&scope, "event_002", 2, "cred_02"),
    ];
    for event in &expected {
        storage
            .put_raw(
                &format!("ledger/metastore/{}.json", event.event_id),
                Bytes::from(serde_json::to_vec_pretty(event).expect("serialize event")),
                WritePrecondition::DoesNotExist,
            )
            .await?;
    }
    backend.clear_ops();

    let held = backend.hold_get(format!(
        "{}/ledger/metastore/event_001.json",
        storage.scope().prefix()
    ));
    let ledger = MetastoreLedger::new(storage)?;
    let mut load = Box::pin(ledger.load_events());
    assert!(futures::poll!(&mut load).is_pending());
    let gets: Vec<_> = backend
        .ops()
        .into_iter()
        .filter_map(|op| match op {
            SpyOp::Get { path, .. } => Some(path),
            _ => None,
        })
        .collect();
    assert_eq!(gets.len(), 1);
    assert!(
        gets.first()
            .is_some_and(|path| path.ends_with("/event_002.json"))
    );
    held.send(()).expect("release first GET");
    assert_eq!(load.await?, expected);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metastore_ledger_load_reports_the_first_path_error() -> Result<()> {
    const FIRST: &str = "ledger/metastore/event_001.json";
    const LATER: &str = "ledger/metastore/event_002.json";
    let backend = Arc::new(
        SpyBackend::new(Arc::new(MemoryBackend::new()))
            .with_read_latency(Duration::from_millis(22)),
    );
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    for path in [LATER, FIRST] {
        storage
            .put_raw(
                path,
                Bytes::from_static(b"invalid JSON"),
                WritePrecondition::None,
            )
            .await?;
    }
    let prefix = storage.scope().prefix();
    backend.add_fail_get_prefix(format!("{prefix}/{LATER}"));
    let ledger = MetastoreLedger::new(storage.clone())?;

    // The later GET fails immediately while the earlier GET is still delayed.
    let error = ledger
        .load_events()
        .await
        .expect_err("malformed earlier event");
    assert!(matches!(
        error,
        CatalogError::Serialization { message } if message.contains(FIRST)
    ));
    let gets: Vec<_> = backend
        .ops()
        .into_iter()
        .filter_map(|op| match op {
            SpyOp::Get { path, .. } => Some(path),
            _ => None,
        })
        .collect();
    assert_eq!(
        gets,
        [format!("{prefix}/{LATER}"), format!("{prefix}/{FIRST}")]
    );

    let listed = backend.hold_next_list();
    let load = ledger.load_events();
    let remove_listed_event = async {
        tokio::time::sleep(Duration::from_millis(44)).await;
        storage.delete(FIRST).await.expect("delete listed event");
        listed.send(Ok(())).expect("unblock LIST");
    };
    let (result, ()) = tokio::join!(load, remove_listed_event);
    assert!(matches!(result, Err(CatalogError::NotFound { name, .. }) if name.contains(FIRST)));

    storage
        .put_raw(
            FIRST,
            Bytes::from_static(b"invalid JSON"),
            WritePrecondition::None,
        )
        .await?;
    backend.add_fail_get_prefix(format!("{prefix}/{FIRST}"));
    assert!(matches!(
        ledger.load_events().await,
        Err(CatalogError::Storage { message }) if message.contains(FIRST)
    ));
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_shares_authority_across_workspace_contexts() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let notebooks = ControlPlaneScope::new("tenant1", "notebooks", "lakehouse")?;
    let pipelines = ControlPlaneScope::new("tenant1", "pipelines", "lakehouse")?;
    let first_storage = ScopedStorage::new_metastore_scoped(backend.clone(), &notebooks)?;
    let second_storage = ScopedStorage::new_metastore_scoped(backend, &pipelines)?;
    let first_ledger = MetastoreLedger::new(first_storage)?;
    let second_ledger = MetastoreLedger::new(second_storage)?;
    let first = scoped_storage_credential_event(&notebooks, "event_001", 1, "cred_01");
    let second = scoped_storage_credential_event(&pipelines, "event_002", 2, "cred_02");

    first_ledger.append_event(&first).await?;
    // Event workspace is provenance, independent of the storage handle's context.
    first_ledger.append_event(&second).await?;
    second_ledger.append_event(&second).await?;

    let events = second_ledger.load_events().await?;
    assert_eq!(events, vec![first, second]);
    assert_eq!(second_ledger.replay().await?.storage_credentials.len(), 2);
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_rejects_wrong_authority_before_storage_io() -> Result<()> {
    let backend = Arc::new(SpyBackend::new(Arc::new(MemoryBackend::new())));
    let scope = ControlPlaneScope::new("tenant1", "notebooks", "lakehouse")?;
    let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope)?;
    let ledger = MetastoreLedger::new(storage)?;

    for wrong in [
        ControlPlaneScope::new("other", "notebooks", "lakehouse")?,
        ControlPlaneScope::new("tenant1", "notebooks", "other")?,
    ] {
        let event = scoped_storage_credential_event(&wrong, "event_001", 1, "cred_01");
        assert!(matches!(
            ledger.append_event(&event).await,
            Err(CatalogError::Validation { .. })
        ));
    }
    let mut unscoped = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    unscoped.scope = None;
    assert!(matches!(
        ledger.append_event(&unscoped).await,
        Err(CatalogError::Validation { .. })
    ));
    assert!(
        backend.ops().is_empty(),
        "rejected events must not touch storage"
    );
    Ok(())
}

#[tokio::test]
async fn workspace_ledger_preserves_workspace_authority_checks() -> Result<()> {
    let backend = Arc::new(SpyBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "notebooks")?;
    let ledger = MetastoreLedger::new(storage)?;
    for (sequence, metastore) in [(1, "lakehouse"), (2, "other")] {
        let scope = ControlPlaneScope::new("tenant1", "notebooks", metastore)?;
        let event = scoped_storage_credential_event(&scope, metastore, sequence, metastore);
        ledger.append_event(&event).await?;
    }
    backend.clear_ops();
    for wrong in [
        ControlPlaneScope::new("other", "notebooks", "lakehouse")?,
        ControlPlaneScope::new("tenant1", "pipelines", "lakehouse")?,
    ] {
        let event = scoped_storage_credential_event(&wrong, "event_003", 3, "cred_03");
        assert!(matches!(
            ledger.append_event(&event).await,
            Err(CatalogError::Validation { .. })
        ));
    }
    assert!(
        backend.ops().is_empty(),
        "rejected events must not touch storage"
    );
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_rejects_unscoped_durable_events() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage)?;
    let event = sample_events().remove(0);

    let err = ledger
        .append_event(&event)
        .await
        .expect_err("durable ledger writes must require scope");

    assert!(err.to_string().contains("scope"), "unexpected error: {err}");
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_rejects_duplicate_event_id_with_different_payload() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage)?;
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    let conflicting = scoped_storage_credential_event(&scope, "event_001", 1, "cred_02");

    ledger.append_event(&first).await?;
    let err = ledger
        .append_event(&conflicting)
        .await
        .expect_err("same event id with different payload must conflict");

    assert!(
        err.to_string().contains("event_001"),
        "unexpected error: {err}"
    );
    let events = ledger.load_events().await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0], first);
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_rejects_duplicate_sequence_for_different_events() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage)?;
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    let conflicting = scoped_storage_credential_event(&scope, "event_002", 1, "cred_02");

    ledger.append_event(&first).await?;
    let err = ledger
        .append_event(&conflicting)
        .await
        .expect_err("different events must not share a replay sequence");

    assert!(
        err.to_string().contains("sequence"),
        "unexpected error: {err}"
    );
    let events = ledger.load_events().await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0], first);
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_does_not_reserve_sequence_for_conflicting_event_id() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage)?;
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    let conflicting = scoped_storage_credential_event(&scope, "event_001", 2, "cred_02");
    let next = scoped_storage_credential_event(&scope, "event_002", 2, "cred_03");

    ledger.append_event(&first).await?;
    assert!(ledger.append_event(&conflicting).await.is_err());
    ledger.append_event(&next).await?;

    let events = ledger.load_events().await?;
    assert_eq!(events.len(), 2);
    assert_eq!(events[0], first);
    assert_eq!(events[1], next);
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_next_sequence_skips_orphan_sequence_reservations() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    storage
        .put_raw(
            "ledger/metastore-sequences/00000000000000000001.event_id",
            Bytes::from_static(b"event_orphan"),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let ledger = MetastoreLedger::new(storage)?;

    assert_eq!(ledger.next_sequence().await?, 2);
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_latest_watermark_tracks_latest_persisted_event() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage)?;
    let scope = test_scope();

    assert!(ledger.latest_watermark().await?.is_none());

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    ledger
        .append_event(&scoped_principal_event(
            &scope,
            "event_005",
            5,
            "principal_01",
        ))
        .await?;

    let watermark = ledger
        .latest_watermark()
        .await?
        .expect("non-empty ledger should have a latest watermark");

    assert_eq!(watermark.event_id, "event_005");
    assert_eq!(watermark.sequence, 5);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_accepts_empty_manifest_for_empty_ledger() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;

    publish_metastore_projection_set(&storage, &ProjectionSet { files: Vec::new() }, 0).await?;

    let published = load_published_storage_governance(&storage).await?;

    assert_eq!(published.ledger_watermark, "empty");
    assert!(published.state.list_storage_credentials().is_empty());
    assert!(published.state.list_external_locations().is_empty());
    assert!(published.state.list_managed_roots().is_empty());
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_requires_latest_ledger_watermark_after_authz_event()
-> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state_at_storage_event = ledger.replay().await?;
    let projection_at_storage_event = build_projection_set(
        &state_at_storage_event,
        &ProjectionRegistry::default(),
        "event_004",
    )?;
    publish_metastore_projection_set(&storage, &projection_at_storage_event, 4).await?;

    ledger
        .append_event(&scoped_principal_event(
            &scope,
            "event_005",
            5,
            "principal_01",
        ))
        .await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("older projection must deny after any newer metastore event");
    assert_projection_stale(err);
    Ok(())
}

/// Production publisher (#362): `publish_current_metastore_projection` reads
/// the ledger, publishes at the exact latest watermark, and is idempotent when
/// the pointer is already current.
#[tokio::test]
async fn publish_current_metastore_projection_publishes_at_latest_watermark() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    // Empty ledger publishes nothing and leaves vending deny-closed.
    assert_eq!(
        publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?,
        MetastoreProjectionPublication::EmptyLedger
    );
    assert!(
        load_published_storage_governance_if_configured(&storage)
            .await?
            .is_none()
    );

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }

    let published =
        publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?;
    let MetastoreProjectionPublication::Published(manifest) = published else {
        panic!("expected publication, got {published:?}");
    };
    assert_eq!(manifest.ledger_watermark_sequence, 4);
    assert_eq!(manifest.ledger_watermark, "event_004");

    // The published projection now serves enforcement reads.
    let loaded = load_published_storage_governance(&storage).await?;
    assert_eq!(loaded.ledger_watermark, "event_004");
    assert!(
        loaded
            .state
            .authority_for_path("workspace1", "gs://bucket/warehouse/orders/day=1/")
            .is_ok()
    );

    // Re-running the publisher without new commits is a no-op.
    assert_eq!(
        publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?,
        MetastoreProjectionPublication::AlreadyCurrent {
            ledger_watermark_sequence: 4
        }
    );
    Ok(())
}

/// Revocation-freshness budget, staleness half (roadmap Phase 6 required
/// test): after a revocation commits to the ledger, a projection that has not
/// yet republished is *stale* and every credential read denies closed (503).
/// After republication the revoked scope no longer resolves. The two halves
/// bound worst-case exposure to `MAX_PROJECTION_STALENESS (0s) +
/// MAX_CREDENTIAL_TTL (3600s)`.
#[tokio::test]
async fn revocation_with_stale_projection_denies_closed_until_republished() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?;
    let fresh = load_published_storage_governance(&storage).await?;
    assert!(
        fresh
            .state
            .authority_for_path("workspace1", "gs://bucket/warehouse/orders/day=1/")
            .is_ok(),
        "pre-revocation projection must govern the path"
    );

    // Revocation commits: the external location transitions to Deleted.
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "event_005",
            5,
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: "loc_orders".to_string(),
                name: "orders".to_string(),
                url: "gs://bucket/warehouse/orders/".to_string(),
                credential_id: "cred_01".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Deleted,
                updated_at_ms: 1_800_000_000_009,
                properties: sensitive_properties(),
            }),
        ))
        .await?;

    // Revocation + stale projection => deny closed. No credential decision can
    // be served from the state that predates the revocation.
    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("stale projection after a revocation must deny closed");
    assert_projection_stale(err);

    // Revocation + fresh projection => the revoked scope cannot be vended.
    let republished =
        publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?;
    let MetastoreProjectionPublication::Published(manifest) = republished else {
        panic!("expected republication, got {republished:?}");
    };
    assert_eq!(manifest.ledger_watermark_sequence, 5);
    let loaded = load_published_storage_governance(&storage).await?;
    assert_eq!(loaded.ledger_watermark, "event_005");
    assert!(
        loaded
            .state
            .authority_for_path("workspace1", "gs://bucket/warehouse/orders/day=1/")
            .is_err(),
        "revoked external location must not govern any path"
    );
    Ok(())
}

/// `load_published_storage_governance_if_configured` distinguishes
/// never-configured scopes (no pointer, `None`) from configured-but-stale
/// scopes (pointer present, deny closed).
#[tokio::test]
async fn optional_storage_governance_load_fails_closed_once_configured() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    assert!(
        load_published_storage_governance_if_configured(&storage)
            .await?
            .is_none(),
        "unconfigured scope must report no governance"
    );

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?;
    assert!(
        load_published_storage_governance_if_configured(&storage)
            .await?
            .is_some(),
        "configured scope must load the published projection"
    );

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_005",
            5,
            "cred_02",
        ))
        .await?;
    let err = load_published_storage_governance_if_configured(&storage)
        .await
        .expect_err("configured-but-stale scope must deny closed");
    assert_projection_stale(err);
    Ok(())
}

/// A landed event whose watermark update was lost is rolled forward, so the
/// reader sees the newer ledger and vending still denies closed, now because
/// the published projection is stale, until the projection is republished.
#[tokio::test]
async fn storage_governance_projection_denies_when_a_landed_event_is_unpublished() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state_at_storage_event = ledger.replay().await?;
    let projection_at_storage_event = build_projection_set(
        &state_at_storage_event,
        &ProjectionRegistry::default(),
        "event_004",
    )?;
    publish_metastore_projection_set(&storage, &projection_at_storage_event, 4).await?;

    write_metastore_event_with_pending_watermark(
        &storage,
        &scoped_storage_credential_event(&scope, "event_005", 5, "cred_02"),
    )
    .await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("an unpublished landed event must keep vending deny-closed");
    assert_projection_stale(err);

    publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?;
    let loaded = load_published_storage_governance(&storage).await?;
    assert_eq!(loaded.ledger_watermark, "event_005");
    Ok(())
}

/// Inside the abandonment bound an append that has not landed keeps readers
/// deny-closed, and no reader fences its slot.
#[tokio::test]
async fn storage_governance_projection_denies_while_an_append_is_in_flight() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    publish_current_metastore_projection(&storage, &ProjectionRegistry::default()).await?;
    reserve_metastore_sequence(&storage, 5, "event_005").await?;
    write_pending_watermark(&storage, "event_005", 5).await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("an in-flight append must keep vending deny-closed");
    assert_latest_watermark_pending(err);
    assert!(
        storage
            .head_raw("ledger/metastore/event_005.json")
            .await?
            .is_none(),
        "a reader must not fence an append inside its bound"
    );
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_missing_latest_marker_repairs_to_real_latest_on_old_idempotent_append()
-> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    let latest = scoped_principal_event(&scope, "event_005", 5, "principal_01");

    ledger.append_event(&first).await?;
    ledger.append_event(&latest).await?;
    storage
        .delete("ledger/metastore-latest/watermark.json")
        .await?;

    ledger.append_event(&first).await?;
    let watermark = ledger
        .latest_watermark()
        .await?
        .expect("latest watermark should be repaired");
    assert_eq!(watermark.event_id, "event_005");
    assert_eq!(watermark.sequence, 5);
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_does_not_advance_latest_over_lower_pending_sequence() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    let blocked = scoped_storage_credential_event(&scope, "event_005", 5, "cred_05");
    let later = scoped_principal_event(&scope, "event_006", 6, "principal_06");

    ledger.append_event(&first).await?;
    storage
        .put_raw(
            "ledger/metastore-sequences/00000000000000000005.event_id",
            Bytes::copy_from_slice(blocked.event_id.as_bytes()),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let pending = MetastoreLedgerWatermark {
        event_id: blocked.event_id.clone(),
        sequence: blocked.sequence,
    };
    let pending_bytes = serde_json::to_vec_pretty(&pending).expect("pending watermark serializes");
    storage
        .put_raw(
            "ledger/metastore-latest/pending.json",
            Bytes::from(pending_bytes),
            WritePrecondition::None,
        )
        .await?;

    let err = ledger
        .append_event(&later)
        .await
        .expect_err("later append must not advance latest over lower pending sequence");
    assert_latest_watermark_pending(err);
    let err = ledger
        .latest_watermark()
        .await
        .expect_err("lower pending sequence must keep readers fail-closed");
    assert_latest_watermark_pending(err);
    assert!(
        storage
            .head_raw("ledger/metastore/event_005.json")
            .await?
            .is_none(),
        "a fresh lower reservation must not be fenced"
    );

    let aged = Arc::new(LedgerFaultBackend::new(Arc::clone(storage.backend())));
    aged.age_heads(SEQUENCE_MARKERS);
    let aged_storage = ScopedStorage::new(aged, "tenant1", "workspace1")?;
    let watermark = MetastoreLedger::new(aged_storage.clone())?
        .latest_watermark()
        .await?
        .expect("an idle lower reservation is settled");
    assert_eq!(watermark, watermark_at("event_006", 6));
    assert_append_aborted(
        &read_ledger_json(&aged_storage, "ledger/metastore/event_005.json").await?,
        "event_005",
        5,
    );
    Ok(())
}

/// A failed event write consumes its sequence with a no-op instead of leaving
/// the pending marker ahead of the watermark, so reads stay available at once.
#[tokio::test]
async fn metastore_ledger_event_write_failure_aborts_its_slot_and_keeps_reads_available()
-> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");
    let failed = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

    ledger.append_event(&first).await?;
    backend.inject(Fault::FailPut, "ledger/metastore/event_002.json");
    let err = ledger
        .append_event(&failed)
        .await
        .expect_err("an event write failure must fail the append");
    assert!(matches!(err, CatalogError::Storage { .. }), "{err:?}");

    let watermark = ledger
        .latest_watermark()
        .await?
        .expect("reads stay available after the failed append");
    assert_eq!(watermark, watermark_at("event_002", 2));
    assert_eq!(
        storage
            .get_raw("ledger/metastore-sequences/00000000000000000002.event_id")
            .await?,
        Bytes::from_static(b"event_002"),
        "the failed append keeps its reservation"
    );
    assert_append_aborted(
        &read_ledger_json(&storage, "ledger/metastore/event_002.json").await?,
        "event_002",
        2,
    );
    let state = ledger.replay().await?;
    assert_eq!(
        state.storage_credentials.keys().collect::<Vec<_>>(),
        vec!["cred_01"]
    );
    assert_eq!(state.ledger_watermark.as_deref(), Some("event_002"));

    let reuse = scoped_storage_credential_event(&scope, "event_002_retry", 2, "cred_02_retry");
    assert_already_reserved(
        ledger
            .append_event(&reuse)
            .await
            .expect_err("the aborted sequence is consumed"),
    );
    let next = scoped_storage_credential_event(&scope, "event_003", 3, "cred_02_retry");
    ledger.append_event(&next).await?;
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_003", 3))
    );
    Ok(())
}

/// An event PUT whose object landed before the call reported an error is the
/// writer's own commit: the append succeeds and no abort takes its slot.
#[tokio::test]
async fn metastore_ledger_commits_an_event_put_that_landed_before_its_error() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let landed = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    backend.inject(Fault::LandThenFailPut, "ledger/metastore/event_002.json");
    ledger.append_event(&landed).await?;

    let stored: MetastoreEvent =
        serde_json::from_slice(&storage.get_raw("ledger/metastore/event_002.json").await?)
            .expect("stored event parses");
    assert_eq!(stored, landed);
    assert_eq!(backend.creates("ledger/metastore/event_002.json"), 1);
    assert_eq!(
        read_durable_watermark(&storage).await?,
        watermark_at("event_002", 2)
    );
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );
    assert!(
        ledger
            .replay()
            .await?
            .storage_credentials
            .contains_key("cred_02")
    );
    Ok(())
}

/// Only byte-identical content counts as the writer's own commit. A different
/// event at the same ID and sequence fails the append when the reread after a
/// read fault finds it, and also when both reads fail and the writer falls
/// back to fencing the slot.
#[tokio::test]
async fn metastore_ledger_never_acknowledges_different_content_after_a_read_fault() -> Result<()> {
    for (fault, times) in [
        (Fault::FailHead, 1),
        (Fault::FailHead, 2),
        (Fault::FailGet, 1),
        (Fault::FailGet, 2),
    ] {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();
        let committed = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");
        let conflicting = scoped_storage_credential_event(&scope, "event_002", 2, "cred_other");

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        ledger.append_event(&committed).await?;
        for _ in 0..times {
            backend.inject(fault.clone(), "ledger/metastore/event_002.json");
        }
        let err = ledger
            .append_event(&conflicting)
            .await
            .expect_err("different content at the slot must never be acknowledged");
        assert!(
            err.to_string()
                .contains("already exists with different content"),
            "{fault:?} x{times}: unexpected error: {err}"
        );

        let stored: MetastoreEvent =
            serde_json::from_slice(&storage.get_raw("ledger/metastore/event_002.json").await?)
                .expect("stored event parses");
        assert_eq!(stored, committed, "{fault:?} x{times}");
        let state = ledger.replay().await?;
        assert!(state.storage_credentials.contains_key("cred_02"));
        assert!(!state.storage_credentials.contains_key("cred_other"));
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_002", 2))
        );
    }
    Ok(())
}

/// A landed event whose watermark update was lost is rolled forward by the
/// next reader with no bound wait.
#[tokio::test]
async fn metastore_ledger_rolls_forward_a_landed_event_whose_watermark_update_was_lost()
-> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    write_metastore_event_with_pending_watermark(
        &storage,
        &scoped_storage_credential_event(&scope, "event_005", 5, "cred_02"),
    )
    .await?;

    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_005", 5))
    );
    assert_eq!(
        read_durable_watermark(&storage).await?,
        watermark_at("event_005", 5)
    );
    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_006",
            6,
            "cred_03",
        ))
        .await?;
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_006", 6))
    );
    Ok(())
}

/// After the pending bound the next reader fences an append that never
/// landed, and the original event can never land afterwards.
#[tokio::test]
async fn metastore_ledger_aborts_an_abandoned_pending_append_after_the_bound() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let original = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    reserve_metastore_sequence(&storage, 2, "event_002").await?;
    write_pending_watermark(&storage, "event_002", 2).await?;
    assert_latest_watermark_pending(
        ledger
            .latest_watermark()
            .await
            .expect_err("a fresh append stays deny-closed"),
    );

    backend.age_heads(PENDING_WATERMARK);
    backend.age_heads(SEQUENCE_MARKERS);
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );
    let aborted = read_ledger_json(&storage, "ledger/metastore/event_002.json").await?;
    assert_append_aborted(&aborted, "event_002", 2);

    assert_append_was_aborted(
        ledger
            .append_event(&original)
            .await
            .expect_err("a late original write must not land"),
    );
    assert_eq!(
        read_ledger_json(&storage, "ledger/metastore/event_002.json").await?,
        aborted
    );
    assert!(
        !ledger
            .replay()
            .await?
            .storage_credentials
            .contains_key("cred_02")
    );
    Ok(())
}

/// A reservation that never reached the pending marker blocks only writers at
/// its sequence; once idle past its bound the next colliding writer fences it.
#[tokio::test]
async fn metastore_ledger_next_writer_settles_an_abandoned_reservation() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let colliding = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    reserve_metastore_sequence(&storage, 2, "event_orphan").await?;

    assert_already_reserved(
        ledger
            .append_event(&colliding)
            .await
            .expect_err("a fresh reservation keeps its sequence"),
    );
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_001", 1))
    );
    assert!(
        storage
            .head_raw("ledger/metastore/event_orphan.json")
            .await?
            .is_none()
    );

    backend.age_heads(SEQUENCE_MARKERS);
    assert_already_reserved(
        ledger
            .append_event(&colliding)
            .await
            .expect_err("the colliding writer still loses its sequence"),
    );
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_orphan", 2))
    );
    assert_append_aborted(
        &read_ledger_json(&storage, "ledger/metastore/event_orphan.json").await?,
        "event_orphan",
        2,
    );
    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_003",
            3,
            "cred_03",
        ))
        .await?;
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_003", 3))
    );
    Ok(())
}

/// The removed delete-on-error path left a pending marker without its
/// reservation. Settlement restores the reservation and fences the slot.
#[tokio::test]
async fn metastore_ledger_settles_legacy_pending_without_a_reservation() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    write_pending_watermark(&storage, "event_002", 2).await?;
    backend.age_heads(PENDING_WATERMARK);

    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );
    assert_eq!(
        storage
            .get_raw("ledger/metastore-sequences/00000000000000000002.event_id")
            .await?,
        Bytes::from_static(b"event_002")
    );
    assert_append_aborted(
        &read_ledger_json(&storage, "ledger/metastore/event_002.json").await?,
        "event_002",
        2,
    );
    Ok(())
}

/// Concurrent readers that all find the same abandoned slot converge on one
/// abort object and one watermark, under many interleavings.
#[tokio::test]
async fn metastore_ledger_concurrent_settlers_converge_on_one_abort() -> Result<()> {
    for seed in 1..=16 {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        reserve_metastore_sequence(&storage, 2, "event_002").await?;
        write_pending_watermark(&storage, "event_002", 2).await?;
        backend.age_heads(PENDING_WATERMARK);
        backend.age_heads(SEQUENCE_MARKERS);
        backend.interleave(seed);

        let readers = futures::future::join_all((0..8).map(|_| ledger.latest_watermark())).await;
        for watermark in readers {
            assert_eq!(
                watermark?,
                Some(watermark_at("event_002", 2)),
                "seed {seed}"
            );
        }
        assert_eq!(
            backend.creates("ledger/metastore/event_002.json"),
            1,
            "seed {seed}"
        );
        assert_append_aborted(
            &read_ledger_json(&storage, "ledger/metastore/event_002.json").await?,
            "event_002",
            2,
        );
        assert_eq!(
            read_durable_watermark(&storage).await?,
            watermark_at("event_002", 2)
        );
    }
    Ok(())
}

/// A settling reader racing the late original write leaves exactly one winner
/// in the slot, and the writer's result agrees with it.
#[tokio::test]
async fn metastore_ledger_settlement_and_late_writer_race_has_one_winner() -> Result<()> {
    let mut outcomes = BTreeMap::new();
    for seed in 1..=24 {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();
        let original = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        reserve_metastore_sequence(&storage, 2, "event_002").await?;
        write_pending_watermark(&storage, "event_002", 2).await?;
        backend.age_heads(PENDING_WATERMARK);
        backend.age_heads(SEQUENCE_MARKERS);
        backend.interleave(seed);

        let (reader, writer) =
            tokio::join!(ledger.latest_watermark(), ledger.append_event(&original));
        assert_eq!(reader?, Some(watermark_at("event_002", 2)), "seed {seed}");
        let slot = read_ledger_json(&storage, "ledger/metastore/event_002.json").await?;
        let committed = ledger
            .replay()
            .await?
            .storage_credentials
            .contains_key("cred_02");
        if slot["mutation"]["kind"] == "append_aborted" {
            assert_append_was_aborted(writer.expect_err("the fenced writer must fail"));
            assert!(!committed, "seed {seed}");
            *outcomes.entry("aborted").or_insert(0) += 1;
        } else {
            writer.unwrap_or_else(|err| panic!("seed {seed}: the winning writer failed: {err}"));
            assert_eq!(
                serde_json::from_value::<MetastoreEvent>(slot).expect("event parses"),
                original
            );
            assert!(committed, "seed {seed}");
            *outcomes.entry("committed").or_insert(0) += 1;
        }
        assert_eq!(backend.creates("ledger/metastore/event_002.json"), 1);
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_002", 2))
        );
    }
    assert_eq!(
        outcomes.len(),
        2,
        "the schedules must exercise both winners: {outcomes:?}"
    );
    Ok(())
}

/// A reservation whose event key holds an event for another slot can never be
/// settled automatically: readers fail closed and the object is untouched.
#[tokio::test]
async fn metastore_ledger_mismatched_slot_fails_closed_without_overwrite() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    let foreign = serde_json::to_vec_pretty(&scoped_storage_credential_event(
        &scope, "event_x", 7, "cred_07",
    ))
    .expect("event serializes");
    storage
        .put_raw(
            "ledger/metastore/event_x.json",
            Bytes::from(foreign.clone()),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    reserve_metastore_sequence(&storage, 2, "event_x").await?;
    write_pending_watermark(&storage, "event_x", 2).await?;
    backend.age_heads(PENDING_WATERMARK);
    backend.age_heads(SEQUENCE_MARKERS);

    assert_latest_watermark_pending(
        ledger
            .latest_watermark()
            .await
            .expect_err("a mismatched slot must fail closed"),
    );
    let head = ledger.inspect_head().await?;
    assert_eq!(head.status, MetastoreLedgerHeadStatus::Blocked);
    assert_eq!(head.slots.len(), 1);
    assert_eq!(head.slots[0].state, MetastoreLedgerSlotState::Mismatch);
    let forced = ledger
        .clone()
        .with_abandon_after(Duration::ZERO)
        .repair_head()
        .await?;
    assert!(forced.actions.is_empty(), "{forced:?}");
    assert_eq!(forced.after.status, MetastoreLedgerHeadStatus::Blocked);
    assert_eq!(
        storage.get_raw("ledger/metastore/event_x.json").await?,
        Bytes::from(foreign)
    );
    assert_eq!(
        read_durable_watermark(&storage).await?,
        watermark_at("event_001", 1)
    );
    Ok(())
}

/// Head inspection reports each reserved slot above the latest watermark.
/// Repair with the default bounds takes no step an ordinary read would not,
/// and a zero bound fences an append that is still inside its bound.
#[tokio::test]
async fn metastore_ledger_inspect_and_repair_report_head_state() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    let head = ledger.inspect_head().await?;
    assert_eq!(head.status, MetastoreLedgerHeadStatus::Clean);
    assert!(head.slots.is_empty());
    assert_eq!(head.watermark, Some(watermark_at("event_001", 1)));
    assert_eq!(head.pending_abandon_after_seconds, 60);
    assert_eq!(head.reserved_abandon_after_seconds, 300);

    reserve_metastore_sequence(&storage, 2, "event_002").await?;
    write_pending_watermark(&storage, "event_002", 2).await?;
    let head = ledger.inspect_head().await?;
    assert_eq!(head.status, MetastoreLedgerHeadStatus::InFlight);
    assert_eq!(head.slots.len(), 1);
    assert_eq!(head.slots[0].sequence, 2);
    assert_eq!(head.slots[0].event_id, "event_002");
    assert_eq!(head.slots[0].state, MetastoreLedgerSlotState::InFlight);
    assert!(head.slots[0].idle_seconds.is_some_and(|idle| idle < 60));

    let repair = ledger.repair_head().await?;
    assert!(repair.actions.is_empty(), "{repair:?}");
    assert_eq!(repair.after.status, MetastoreLedgerHeadStatus::InFlight);
    assert!(
        storage
            .head_raw("ledger/metastore/event_002.json")
            .await?
            .is_none()
    );

    let forced = ledger
        .clone()
        .with_abandon_after(Duration::ZERO)
        .repair_head()
        .await?;
    assert_eq!(
        forced.before.slots[0].state,
        MetastoreLedgerSlotState::Abandoned
    );
    assert_eq!(
        forced.actions,
        vec![MetastoreLedgerRepairAction {
            action: MetastoreLedgerRepairKind::Aborted,
            sequence: 2,
            event_id: "event_002".to_string(),
        }]
    );
    assert_eq!(forced.after.status, MetastoreLedgerHeadStatus::Clean);
    assert_eq!(forced.after.watermark, Some(watermark_at("event_002", 2)));
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );

    // Without the slot-ownership protocol, settling that no-op again is no action.
    let older = serde_json::to_vec_pretty(&watermark_at("event_001", 1)).expect("watermark");
    storage
        .put_raw(
            "ledger/metastore-latest/watermark.json",
            Bytes::from(older),
            WritePrecondition::None,
        )
        .await?;
    let again = ledger.repair_head().await?;
    assert!(again.actions.is_empty(), "{again:?}");
    assert_eq!(again.after.watermark, Some(watermark_at("event_002", 2)));
    Ok(())
}

/// While the latest watermark marker exists, a reader settles at most
/// `MAX_AUTOMATIC_SETTLE_SLOTS` slots per call and fails closed beyond that;
/// a writer settling up to its own event is not capped.
#[tokio::test]
async fn metastore_ledger_caps_reader_settlement_span() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let far = MAX_AUTOMATIC_SETTLE_SLOTS + 2;

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    write_metastore_event_with_pending_watermark(
        &storage,
        &scoped_storage_credential_event(&scope, "event_far", far, "cred_far"),
    )
    .await?;
    assert_latest_watermark_pending(
        ledger
            .latest_watermark()
            .await
            .expect_err("a reader must not walk past the span cap"),
    );

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_next",
            far + 1,
            "cred_next",
        ))
        .await?;
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_next", far + 1))
    );
    Ok(())
}

/// A watermark CAS that loses to a different event at the same sequence is
/// a conflict the reader cannot resolve, so it fails closed.
#[tokio::test]
async fn metastore_ledger_reader_fails_closed_on_a_conflicting_watermark() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    write_metastore_event_with_pending_watermark(
        &storage,
        &scoped_storage_credential_event(&scope, "event_002", 2, "cred_02"),
    )
    .await?;
    backend.inject(
        Fault::WriteBeforePut(Bytes::from(
            serde_json::to_vec_pretty(&watermark_at("event_other", 2)).expect("serializes"),
        )),
        "ledger/metastore-latest/watermark.json",
    );

    let err = ledger
        .latest_watermark()
        .await
        .expect_err("a conflicting watermark must fail closed");
    assert!(
        matches!(err, CatalogError::InvariantViolation { .. }),
        "{err:?}"
    );
    Ok(())
}

/// A reader whose watermark write fails with a storage error still serves the
/// prefix it settled: every slot in it is decided and keeps its reservation,
/// so the next reader computes and persists the same watermark.
#[tokio::test]
async fn metastore_ledger_reader_serves_the_settled_prefix_when_its_watermark_write_fails()
-> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    write_metastore_event_with_pending_watermark(
        &storage,
        &scoped_storage_credential_event(&scope, "event_002", 2, "cred_02"),
    )
    .await?;
    backend.inject(Fault::FailPut, "ledger/metastore-latest/watermark.json");

    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );
    assert_eq!(
        read_durable_watermark(&storage).await?,
        watermark_at("event_001", 1),
        "the failed write left the marker behind"
    );
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );
    assert_eq!(
        read_durable_watermark(&storage).await?,
        watermark_at("event_002", 2)
    );
    Ok(())
}

/// A ledger without a watermark marker is walked from the start however long
/// it is, so neither readers nor writers are capped on the bootstrap walk.
#[tokio::test]
async fn metastore_ledger_bootstraps_a_missing_watermark_over_a_long_ledger() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let length = 1_100;

    for sequence in 1..=length {
        let event = scoped_principal_event(
            &scope,
            &format!("event_{sequence:05}"),
            sequence,
            &format!("principal_{sequence:05}"),
        );
        storage
            .put_raw(
                &format!("ledger/metastore/{}.json", event.event_id),
                Bytes::from(serde_json::to_vec_pretty(&event).expect("event serializes")),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        reserve_metastore_sequence(&storage, sequence, &event.event_id).await?;
    }
    write_pending_watermark(&storage, &format!("event_{length:05}"), length).await?;

    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at(&format!("event_{length:05}"), length))
    );
    let next = length + 1;
    ledger
        .append_event(&scoped_principal_event(
            &scope,
            &format!("event_{next:05}"),
            next,
            "principal_next",
        ))
        .await?;
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at(&format!("event_{next:05}"), next))
    );
    Ok(())
}

/// Settlement raises the pending watermark over a slot before it writes the
/// slot's abort. When a writer that fences an idle reservation, or an operator
/// repair, then fails to advance the latest watermark, the pending watermark
/// still covers the abort: the next read settles over it and the governance
/// view targets the next sequence. Without that cover reads stay on their
/// fast path below the abort, and every governance write fails because replay
/// is ahead of the latest watermark.
#[tokio::test]
async fn metastore_ledger_covers_a_fenced_slot_with_pending_before_its_watermark_write()
-> Result<()> {
    for repair in [false, true] {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        reserve_metastore_sequence(&storage, 2, "event_orphan").await?;
        backend.age_heads(SEQUENCE_MARKERS);
        backend.inject(Fault::FailPut, LATEST_WATERMARK);

        if repair {
            ledger
                .repair_head()
                .await
                .expect_err("the failed watermark write fails the repair");
        } else {
            assert_already_reserved(
                ledger
                    .append_event(&scoped_storage_credential_event(
                        &scope,
                        "event_002",
                        2,
                        "cred_02",
                    ))
                    .await
                    .expect_err("the colliding writer loses its sequence"),
            );
        }
        assert_append_aborted(
            &read_ledger_json(&storage, "ledger/metastore/event_orphan.json").await?,
            "event_orphan",
            2,
        );
        assert_eq!(
            read_durable_watermark(&storage).await?,
            watermark_at("event_001", 1),
            "repair {repair}: the failed write left the latest watermark behind"
        );
        assert_eq!(
            read_pending_watermark(&storage).await?,
            watermark_at("event_orphan", 2),
            "repair {repair}: the pending watermark must cover the fenced slot"
        );

        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_orphan", 2)),
            "repair {repair}"
        );
        let (state, next) = ledger.governance_mutation_view().await?;
        assert_eq!(next, 3, "repair {repair}");
        assert_eq!(state.ledger_watermark.as_deref(), Some("event_orphan"));
    }
    Ok(())
}

/// A writer whose own storage call fails after its reservation and before
/// its event write decides its slot at once: it raises the pending watermark
/// over the slot and fences it, so reads settle without waiting for a bound
/// and the next sequence appends.
#[tokio::test]
async fn metastore_ledger_writer_fences_its_own_slot_after_a_fault_before_its_event_write()
-> Result<()> {
    let event_key = "ledger/metastore/event_002.json";
    let cases = vec![
        (
            "both reads of the event key fail",
            vec![(Fault::FailHead, event_key), (Fault::FailHead, event_key)],
        ),
        (
            "the pending write fails",
            vec![(Fault::FailPut, PENDING_WATERMARK)],
        ),
        (
            "the pending write lands, then reports an error",
            vec![(Fault::LandThenFailPut, PENDING_WATERMARK)],
        ),
    ];
    for (case, faults) in cases {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        for (fault, suffix) in faults {
            backend.inject(fault, suffix);
        }
        let err = ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_002",
                2,
                "cred_02",
            ))
            .await
            .expect_err(case);
        assert!(
            matches!(err, CatalogError::Storage { .. }),
            "{case}: {err:?}"
        );

        assert_append_aborted(
            &read_ledger_json(&storage, event_key).await?,
            "event_002",
            2,
        );
        assert_eq!(
            read_pending_watermark(&storage).await?,
            watermark_at("event_002", 2),
            "{case}: the pending watermark must cover the fenced slot"
        );
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_002", 2)),
            "{case}: reads settle with no bound wait"
        );
        assert!(
            !ledger
                .replay()
                .await?
                .storage_credentials
                .contains_key("cred_02"),
            "{case}"
        );
        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_003",
                3,
                "cred_03",
            ))
            .await
            .unwrap_or_else(|err| panic!("{case}: the next sequence must append: {err}"));
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_003", 3)),
            "{case}"
        );
    }
    Ok(())
}

/// A read of an absent event key issues no GET, so a GET fault on that key
/// first hits the writer's own settlement after its event landed. The append
/// reports the error, its event stays committed rather than fenced, and the
/// next read rolls it into the latest watermark with no bound wait.
#[tokio::test]
async fn metastore_ledger_rolls_forward_an_event_whose_writer_failed_to_settle_it() -> Result<()> {
    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();
    let landed = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    backend.inject(Fault::FailGet, "ledger/metastore/event_002.json");
    let err = ledger
        .append_event(&landed)
        .await
        .expect_err("the failed settlement read fails the append");
    assert!(matches!(err, CatalogError::Storage { .. }), "{err:?}");

    let stored: MetastoreEvent =
        serde_json::from_slice(&storage.get_raw("ledger/metastore/event_002.json").await?)
            .expect("stored event parses");
    assert_eq!(stored, landed, "the writer must not fence its own event");
    assert_eq!(
        read_durable_watermark(&storage).await?,
        watermark_at("event_001", 1)
    );
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2))
    );
    assert!(
        ledger
            .replay()
            .await?
            .storage_credentials
            .contains_key("cred_02")
    );
    Ok(())
}

/// A reservation write that fails leaves nothing to settle, so a retry at the
/// same sequence appends. A reservation whose object landed before the call
/// reported an error counts as this append's own, and the append commits.
#[tokio::test]
async fn metastore_ledger_reservation_write_errors_leave_the_head_settled() -> Result<()> {
    let reservation = "ledger/metastore-sequences/00000000000000000002.event_id";
    for landed in [false, true] {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();
        let event = scoped_storage_credential_event(&scope, "event_002", 2, "cred_02");

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        let fault = if landed {
            Fault::LandThenFailPut
        } else {
            Fault::FailPut
        };
        backend.inject(fault, reservation);
        let appended = ledger.append_event(&event).await;
        if landed {
            appended?;
        } else {
            let err = appended.expect_err("a failed reservation write fails the append");
            assert!(matches!(err, CatalogError::Storage { .. }), "{err:?}");
            assert!(
                storage.head_raw(reservation).await?.is_none(),
                "the failed write leaves no reservation"
            );
            assert_eq!(
                read_pending_watermark(&storage).await?,
                watermark_at("event_001", 1)
            );
            assert_eq!(
                ledger.latest_watermark().await?,
                Some(watermark_at("event_001", 1))
            );
            ledger.append_event(&event).await?;
        }
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_002", 2)),
            "landed {landed}"
        );
        assert!(
            ledger
                .replay()
                .await?
                .storage_credentials
                .contains_key("cred_02"),
            "landed {landed}"
        );
    }
    Ok(())
}

/// A read fault on the event key is retried before the writer decides its
/// slot, because deciding the slot raises the pending watermark over it.
/// When the key already holds another slot's event, as it does for a reused
/// event ID, the reread finds that event: the append is rejected, its fresh
/// reservation is released and the pending watermark is untouched, so later
/// reads and appends are unaffected. Deciding the slot instead would cover it
/// with a pending watermark whose event key can never hold its event, and
/// every later read would stop at that slot.
#[tokio::test]
async fn metastore_ledger_rereads_the_event_key_before_covering_its_slot() -> Result<()> {
    let reservation = "ledger/metastore-sequences/00000000000000000002.event_id";
    for fault in [Fault::FailHead, Fault::FailGet] {
        let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
        let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        backend.inject(fault.clone(), "ledger/metastore/event_001.json");
        let err = ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                2,
                "cred_reused",
            ))
            .await
            .expect_err("a reused event ID must not take a second slot");
        assert!(
            err.to_string()
                .contains("already exists with different content"),
            "{fault:?}: unexpected error: {err}"
        );
        assert!(
            storage.head_raw(reservation).await?.is_none(),
            "{fault:?}: the fresh reservation must be released"
        );
        assert_eq!(
            read_pending_watermark(&storage).await?,
            watermark_at("event_001", 1),
            "{fault:?}: the pending watermark must stay untouched"
        );
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_001", 1)),
            "{fault:?}"
        );
        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_002",
                2,
                "cred_02",
            ))
            .await?;
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_002", 2)),
            "{fault:?}"
        );
    }
    Ok(())
}

/// Each abandonment bound applies to its own kind of slot. The slot that the
/// pending watermark names is fenced once it has been idle for the 60 s
/// pending bound, measured from the later of its reservation and the pending
/// watermark. A reservation that the pending watermark does not cover keeps
/// its sequence until the 300 s reservation bound has passed.
#[tokio::test]
async fn metastore_ledger_applies_each_abandonment_bound_to_its_own_slot() -> Result<()> {
    let idle = chrono::Duration::seconds(120);
    let scope = test_scope();
    let first = scoped_storage_credential_event(&scope, "event_001", 1, "cred_01");

    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    ledger.append_event(&first).await?;
    reserve_metastore_sequence(&storage, 2, "event_002").await?;
    write_pending_watermark(&storage, "event_002", 2).await?;
    backend.age_heads_by(SEQUENCE_MARKERS, idle);
    assert_latest_watermark_pending(
        ledger
            .latest_watermark()
            .await
            .expect_err("a pending watermark written just now keeps the slot in flight"),
    );
    backend.age_heads_by(PENDING_WATERMARK, idle);
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_002", 2)),
        "the pending bound has passed for the slot the pending watermark names"
    );
    assert_append_aborted(
        &read_ledger_json(&storage, "ledger/metastore/event_002.json").await?,
        "event_002",
        2,
    );

    let backend = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    ledger.append_event(&first).await?;
    reserve_metastore_sequence(&storage, 2, "event_orphan").await?;
    backend.age_heads_by(SEQUENCE_MARKERS, idle);
    assert_already_reserved(
        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_002",
                2,
                "cred_02",
            ))
            .await
            .expect_err("a reservation inside its bound keeps its sequence"),
    );
    assert!(
        storage
            .head_raw("ledger/metastore/event_orphan.json")
            .await?
            .is_none(),
        "a reservation inside the 300 s bound must not be fenced"
    );
    assert_eq!(
        ledger.latest_watermark().await?,
        Some(watermark_at("event_001", 1))
    );
    Ok(())
}

/// An older binary's delete-on-error path could delete the reservation of an
/// event whose write had in fact landed. Settlement restores the reservation
/// that the pending watermark names and rolls the landed event forward,
/// whether a read or an operator repair settles it, and the repair reports
/// both steps.
#[tokio::test]
async fn metastore_ledger_rolls_forward_a_landed_event_whose_reservation_was_deleted() -> Result<()>
{
    let reservation = "ledger/metastore-sequences/00000000000000000002.event_id";
    for repair in [false, true] {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
        let ledger = MetastoreLedger::new(storage.clone())?;
        let scope = test_scope();

        ledger
            .append_event(&scoped_storage_credential_event(
                &scope,
                "event_001",
                1,
                "cred_01",
            ))
            .await?;
        write_metastore_event_with_pending_watermark(
            &storage,
            &scoped_storage_credential_event(&scope, "event_002", 2, "cred_02"),
        )
        .await?;
        storage.delete(reservation).await?;

        if repair {
            let repaired = ledger.repair_head().await?;
            assert_eq!(repaired.before.slots.len(), 1);
            assert_eq!(
                repaired.before.slots[0].state,
                MetastoreLedgerSlotState::ReservationMissing
            );
            assert_eq!(
                repaired.actions,
                vec![
                    MetastoreLedgerRepairAction {
                        action: MetastoreLedgerRepairKind::ReservationRestored,
                        sequence: 2,
                        event_id: "event_002".to_string(),
                    },
                    MetastoreLedgerRepairAction {
                        action: MetastoreLedgerRepairKind::RolledForward,
                        sequence: 2,
                        event_id: "event_002".to_string(),
                    },
                ]
            );
            assert_eq!(repaired.after.status, MetastoreLedgerHeadStatus::Clean);
        }
        assert_eq!(
            ledger.latest_watermark().await?,
            Some(watermark_at("event_002", 2)),
            "repair {repair}"
        );
        assert_eq!(
            storage.get_raw(reservation).await?,
            Bytes::from_static(b"event_002"),
            "repair {repair}: the reservation is restored"
        );
        assert!(
            ledger
                .replay()
                .await?
                .storage_credentials
                .contains_key("cred_02"),
            "repair {repair}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn metastore_ledger_corrupt_latest_marker_fails_closed() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    ledger
        .append_event(&scoped_storage_credential_event(
            &scope,
            "event_001",
            1,
            "cred_01",
        ))
        .await?;
    storage
        .put_raw(
            "ledger/metastore-latest/watermark.json",
            Bytes::from_static(b"not-json"),
            WritePrecondition::None,
        )
        .await?;

    let err = ledger
        .latest_watermark()
        .await
        .expect_err("corrupt latest marker must fail closed");
    assert!(matches!(err, CatalogError::Serialization { .. }));
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_uses_ledger_when_sidecar_marker_is_missing() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state_at_storage_event = ledger.replay().await?;
    let projection_at_storage_event = build_projection_set(
        &state_at_storage_event,
        &ProjectionRegistry::default(),
        "event_004",
    )?;
    publish_metastore_projection_set(&storage, &projection_at_storage_event, 4).await?;

    write_metastore_event_without_projection_sidecar(
        &storage,
        &scoped_storage_credential_event(&scope, "event_005", 5, "cred_02"),
    )
    .await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("ledger event without sidecar marker must still make projection stale");
    assert_projection_stale(err);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_accepts_latest_non_storage_event_watermark() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    ledger
        .append_event(&scoped_principal_event(
            &scope,
            "event_005",
            5,
            "principal_01",
        ))
        .await?;

    let latest_state = ledger.replay().await?;
    let latest_projection =
        build_projection_set(&latest_state, &ProjectionRegistry::default(), "event_005")?;
    publish_metastore_projection_set(&storage, &latest_projection, 5).await?;

    let published = load_published_storage_governance(&storage).await?;

    assert_eq!(published.ledger_watermark, "event_005");
    assert_eq!(published.state.list_external_locations().len(), 1);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_reuses_hot_state() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(backend));
    let storage = ScopedStorage::new(spy.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(&storage, &projection, 4).await?;

    let cache = PublishedStorageGovernanceCache::default();
    let first = cache.load(&storage).await?;
    spy.clear_ops();
    let second = cache.load(&storage).await?;

    assert_eq!(first.ledger_watermark, second.ledger_watermark);
    let parquet_gets = spy
        .ops()
        .into_iter()
        .filter(|op| {
            matches!(
                op,
                SpyOp::Get { path, .. } if path.ends_with("storage_governance.parquet")
            )
        })
        .collect::<Vec<_>>();
    assert!(
        parquet_gets.is_empty(),
        "hot load should reuse cached projection state"
    );
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_hot_hit_does_not_read_ledger_events() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let spy = Arc::new(SpyBackend::new(backend));
    let storage = ScopedStorage::new(spy.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(&storage, &projection, 4).await?;

    let cache = PublishedStorageGovernanceCache::default();
    cache.load(&storage).await?;
    spy.clear_ops();
    cache.load(&storage).await?;

    let ledger_event_ops = spy
        .ops()
        .into_iter()
        .filter(|op| match op {
            SpyOp::List { prefix } => {
                prefix.ends_with("ledger/metastore/")
                    || prefix.ends_with("ledger/metastore-sequences/")
            }
            SpyOp::Get { path, .. } => path.contains("/ledger/metastore/"),
            _ => false,
        })
        .collect::<Vec<_>>();
    assert!(
        ledger_event_ops.is_empty(),
        "hot freshness check must not list/read ledger event files or scan sequence markers: {ledger_event_ops:?}"
    );
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_is_scoped_by_tenant_workspace() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage_a = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let storage_b = ScopedStorage::new(backend, "tenant2", "workspace2")?;
    let scope_a = ControlPlaneScope::workspace_alias("tenant1", "workspace1")?;
    let scope_b = ControlPlaneScope::workspace_alias("tenant2", "workspace2")?;

    publish_storage_governance_projection(
        &storage_a,
        scoped_storage_governance_events_for_scope(
            &scope_a,
            "workspace1",
            "gs://bucket-a/warehouse/orders/",
            "gs://bucket-a/managed/",
        ),
    )
    .await?;
    publish_storage_governance_projection(
        &storage_b,
        scoped_storage_governance_events_for_scope(
            &scope_b,
            "workspace2",
            "gs://bucket-b/warehouse/orders/",
            "gs://bucket-b/managed/",
        ),
    )
    .await?;

    let cache = PublishedStorageGovernanceCache::default();
    let first = cache.load(&storage_a).await?;
    let second = cache.load(&storage_b).await?;

    assert_eq!(first.ledger_watermark, "event_004");
    assert_eq!(second.ledger_watermark, "event_004");
    let second_location = second
        .state
        .get_external_location("loc_orders")
        .expect("scope B external location");
    assert_eq!(
        second_location.path.canonical_uri(),
        "gs://bucket-b/warehouse/orders/"
    );
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_validates_hot_manifest_file_shape() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;

    let mut manifest = publish_storage_governance_projection(
        &storage,
        scoped_storage_governance_events(&test_scope()),
    )
    .await?;

    let cache = PublishedStorageGovernanceCache::default();
    cache.load(&storage).await?;

    manifest
        .files
        .retain(|file| file.file_name != STORAGE_GOVERNANCE_PROJECTION);
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).expect("manifest should serialize");
    storage
        .put_raw(
            "manifests/metastore_projection/00000000000000000004.json",
            Bytes::from(manifest_bytes),
            WritePrecondition::None,
        )
        .await?;

    let err = cache
        .load(&storage)
        .await
        .expect_err("hot cache must not bypass missing storage-governance file");
    assert_projection_missing(err);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_validates_hot_projection_object_exists() -> Result<()>
{
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;

    publish_storage_governance_projection(
        &storage,
        scoped_storage_governance_events(&test_scope()),
    )
    .await?;

    let cache = PublishedStorageGovernanceCache::default();
    cache.load(&storage).await?;
    storage.delete(&storage_governance_snapshot_path(4)).await?;

    let err = cache
        .load(&storage)
        .await
        .expect_err("hot cache must not bypass a missing projection object");
    assert_projection_unavailable(err);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_rejects_same_id_manifest_metadata_change() -> Result<()>
{
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;

    let mut manifest = publish_storage_governance_projection(
        &storage,
        scoped_storage_governance_events(&test_scope()),
    )
    .await?;

    let cache = PublishedStorageGovernanceCache::default();
    cache.load(&storage).await?;

    let file = manifest
        .files
        .iter_mut()
        .find(|file| file.file_name == STORAGE_GOVERNANCE_PROJECTION)
        .expect("storage-governance manifest file");
    file.row_count = file.row_count.saturating_add(1);
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).expect("manifest should serialize");
    storage
        .put_raw(
            "manifests/metastore_projection/00000000000000000004.json",
            Bytes::from(manifest_bytes),
            WritePrecondition::None,
        )
        .await?;

    let err = cache
        .load(&storage)
        .await
        .expect_err("hot cache must not reuse state across changed manifest metadata");
    assert_projection_unsupported(err);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_reloads_same_identity_object_replacement() -> Result<()>
{
    let backend = Arc::new(CacheRaceBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;

    publish_storage_governance_projection(
        &storage,
        scoped_storage_governance_events(&test_scope()),
    )
    .await?;
    let path = storage_governance_snapshot_path(4);
    let original_meta = storage
        .head_raw(&path)
        .await?
        .expect("storage-governance projection object");
    backend.pin_identity(&original_meta.path, &original_meta);

    let cache = PublishedStorageGovernanceCache::default();
    let first = cache.load(&storage).await?;
    assert_eq!(
        first
            .state
            .get_external_location("loc_orders")
            .expect("original external location")
            .path
            .canonical_uri(),
        "gs://bucket/warehouse/orders/"
    );

    tokio::time::sleep(Duration::from_millis(1)).await;
    let replacement =
        storage_governance_projection_bytes_with_external_url("gs://bucket/warehouse/returns/")?;
    storage
        .put_raw(&path, replacement, WritePrecondition::None)
        .await?;

    let second = cache.load(&storage).await?;
    assert_eq!(
        second
            .state
            .get_external_location("loc_orders")
            .expect("replacement external location")
            .path
            .canonical_uri(),
        "gs://bucket/warehouse/returns/"
    );
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_cache_revalidates_after_refresh_wait() -> Result<()> {
    let backend = Arc::new(CacheRaceBackend::new(Arc::new(MemoryBackend::new())));
    let storage = ScopedStorage::new(backend.clone(), "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(&storage, &projection, 4).await?;
    let storage_governance_backend_path = storage
        .head_raw(&storage_governance_snapshot_path(4))
        .await?
        .expect("storage-governance projection object")
        .path;

    let cache = Arc::new(PublishedStorageGovernanceCache::default());
    backend.block_get_once(&storage_governance_backend_path);

    let first_cache = Arc::clone(&cache);
    let first_storage = storage.clone();
    let first = tokio::spawn(async move { first_cache.load(&first_storage).await });
    backend.wait_for_blocked_get().await;

    let second_cache = Arc::clone(&cache);
    let second_storage = storage.clone();
    let second = tokio::spawn(async move { second_cache.load(&second_storage).await });
    backend.wait_for_storage_governance_heads(4).await;

    ledger
        .append_event(&scoped_principal_event(
            &scope,
            "event_005",
            5,
            "principal_01",
        ))
        .await?;
    let latest_state = ledger.replay().await?;
    let latest_projection =
        build_projection_set(&latest_state, &ProjectionRegistry::default(), "event_005")?;
    publish_metastore_projection_set(&storage, &latest_projection, 5).await?;

    backend.release_blocked_get();
    let first = first.await.expect("first cache load task")?;
    let second = second.await.expect("second cache load task")?;

    assert_eq!(first.ledger_watermark, "event_004");
    assert_eq!(second.ledger_watermark, "event_005");
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_denies_manifest_ahead_of_ledger() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(&storage, &projection, 5).await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("manifest sequence ahead of ledger must deny closed");
    assert_projection_stale(err);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_denies_corrupt_projection_file() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(&storage, &projection, 4).await?;

    storage
        .put_raw(
            &storage_governance_snapshot_path(4),
            Bytes::from_static(b"not a parquet file"),
            WritePrecondition::None,
        )
        .await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("corrupt storage-governance projection must deny closed");
    assert_projection_unavailable(err);
    Ok(())
}

#[tokio::test]
async fn storage_governance_projection_denies_row_watermark_mismatch() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(&storage, &projection, 4).await?;

    let mut rows = projection
        .file(STORAGE_GOVERNANCE_PROJECTION)
        .expect("storage-governance projection")
        .rows
        .clone();
    for row in &mut rows {
        row.ledger_watermark = "event_003".to_string();
    }
    storage
        .put_raw(
            &storage_governance_snapshot_path(4),
            write_metastore_objects(&rows)?,
            WritePrecondition::None,
        )
        .await?;

    let err = load_published_storage_governance(&storage)
        .await
        .expect_err("row watermark mismatch must deny closed");
    assert_projection_unsupported(err);
    Ok(())
}

#[tokio::test]
async fn stale_projection_publish_does_not_roll_back_pointer() -> Result<()> {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend, "tenant1", "workspace1")?;
    let ledger = MetastoreLedger::new(storage.clone())?;
    let scope = test_scope();

    for event in scoped_storage_governance_events(&scope) {
        ledger.append_event(&event).await?;
    }
    let state_at_storage_event = ledger.replay().await?;
    let old_projection = build_projection_set(
        &state_at_storage_event,
        &ProjectionRegistry::default(),
        "event_004",
    )?;
    publish_metastore_projection_set(&storage, &old_projection, 4).await?;

    ledger
        .append_event(&scoped_principal_event(
            &scope,
            "event_005",
            5,
            "principal_01",
        ))
        .await?;
    let latest_state = ledger.replay().await?;
    let latest_projection =
        build_projection_set(&latest_state, &ProjectionRegistry::default(), "event_005")?;
    publish_metastore_projection_set(&storage, &latest_projection, 5).await?;

    let err = publish_metastore_projection_set(&storage, &old_projection, 4)
        .await
        .expect_err("stale publisher must not move pointer backward");
    assert!(
        matches!(
            err,
            CatalogError::PreconditionFailed { .. } | CatalogError::CasFailed { .. }
        ),
        "unexpected stale publish error: {err:?}"
    );

    let published = load_published_storage_governance(&storage).await?;
    assert_eq!(published.ledger_watermark, "event_005");
    Ok(())
}

#[test]
fn projection_specs_hide_storage_governance_from_tenant_visibility() {
    let registry = ProjectionRegistry::default();
    let specs = registry.specs();

    let storage_governance = specs
        .iter()
        .find(|spec| spec.file_name == STORAGE_GOVERNANCE_PROJECTION)
        .expect("storage-governance projection spec");
    let metastore_objects = specs
        .iter()
        .find(|spec| spec.file_name == METASTORE_OBJECTS_PROJECTION)
        .expect("metastore object projection spec");

    assert!(!storage_governance.tenant_visible);
    assert!(metastore_objects.tenant_visible);
}

#[test]
fn pointer_publication_is_all_or_nothing() {
    let previous = PublishedProjectionSet::empty("manifest_old", "event_001");
    let candidate = PublishedProjectionSet::empty("manifest_new", "event_003");

    let failed = complete_pointer_publication(
        previous.clone(),
        candidate.clone(),
        PointerPublishResult::CasFailed,
    );
    let published =
        complete_pointer_publication(previous, candidate, PointerPublishResult::Published);

    assert_eq!(failed.manifest_id, "manifest_old");
    assert_eq!(failed.ledger_watermark, "event_001");
    assert_eq!(published.manifest_id, "manifest_new");
    assert_eq!(published.ledger_watermark, "event_003");
}

#[derive(Debug, Clone)]
struct PinnedIdentity {
    size: u64,
    version: String,
    etag: Option<String>,
}

struct CacheRaceBackend {
    inner: Arc<dyn StorageBackend>,
    pinned_identities: std::sync::Mutex<BTreeMap<String, PinnedIdentity>>,
    block_get_path: std::sync::Mutex<Option<String>>,
    blocked_get_seen: AtomicBool,
    blocked_get: tokio::sync::Notify,
    release_get_seen: AtomicBool,
    release_get: tokio::sync::Notify,
    storage_governance_heads: AtomicUsize,
    storage_governance_head_notify: tokio::sync::Notify,
}

impl std::fmt::Debug for CacheRaceBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheRaceBackend")
            .field(
                "storage_governance_heads",
                &self.storage_governance_heads.load(Ordering::SeqCst),
            )
            .finish_non_exhaustive()
    }
}

impl CacheRaceBackend {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            pinned_identities: std::sync::Mutex::new(BTreeMap::new()),
            block_get_path: std::sync::Mutex::new(None),
            blocked_get_seen: AtomicBool::new(false),
            blocked_get: tokio::sync::Notify::new(),
            release_get_seen: AtomicBool::new(false),
            release_get: tokio::sync::Notify::new(),
            storage_governance_heads: AtomicUsize::new(0),
            storage_governance_head_notify: tokio::sync::Notify::new(),
        }
    }

    fn pin_identity(&self, path: &str, meta: &ObjectMeta) {
        self.pinned_identities
            .lock()
            .expect("pinned identity lock")
            .insert(
                path.to_string(),
                PinnedIdentity {
                    size: meta.size,
                    version: meta.version.clone(),
                    etag: meta.etag.clone(),
                },
            );
    }

    fn block_get_once(&self, path: &str) {
        *self.block_get_path.lock().expect("block get lock") = Some(path.to_string());
    }

    async fn wait_for_blocked_get(&self) {
        while !self.blocked_get_seen.load(Ordering::SeqCst) {
            self.blocked_get.notified().await;
        }
    }

    fn release_blocked_get(&self) {
        self.release_get_seen.store(true, Ordering::SeqCst);
        self.release_get.notify_one();
    }

    async fn wait_for_storage_governance_heads(&self, expected: usize) {
        while self.storage_governance_heads.load(Ordering::SeqCst) < expected {
            self.storage_governance_head_notify.notified().await;
        }
    }
}

#[async_trait]
impl StorageBackend for CacheRaceBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let should_block = {
            let mut block_get_path = self.block_get_path.lock().expect("block get lock");
            if block_get_path.as_deref() == Some(path) {
                block_get_path.take();
                true
            } else {
                false
            }
        };
        if should_block {
            self.blocked_get_seen.store(true, Ordering::SeqCst);
            self.blocked_get.notify_one();
            while !self.release_get_seen.load(Ordering::SeqCst) {
                self.release_get.notified().await;
            }
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let mut meta = self.inner.head(path).await?;
        if path.ends_with(STORAGE_GOVERNANCE_PROJECTION) {
            self.storage_governance_heads.fetch_add(1, Ordering::SeqCst);
            self.storage_governance_head_notify.notify_waiters();
        }
        if let Some(meta) = meta.as_mut()
            && let Some(identity) = self
                .pinned_identities
                .lock()
                .expect("pinned identity lock")
                .get(path)
        {
            meta.size = identity.size;
            meta.version.clone_from(&identity.version);
            meta.etag.clone_from(&identity.etag);
        }
        Ok(meta)
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// Key fragment of the metastore ledger's sequence reservations.
const SEQUENCE_MARKERS: &str = "ledger/metastore-sequences/";
/// Key of the metastore ledger's pending watermark.
const PENDING_WATERMARK: &str = "ledger/metastore-latest/pending.json";
/// Key of the metastore ledger's latest watermark.
const LATEST_WATERMARK: &str = "ledger/metastore-latest/watermark.json";

/// A one-shot storage fault on the next operation whose key ends with the
/// registered suffix.
#[derive(Clone, Debug)]
enum Fault {
    /// The PUT fails without writing.
    FailPut,
    /// The PUT writes, then reports an error, as a lost response does.
    LandThenFailPut,
    /// The HEAD fails.
    FailHead,
    /// The GET fails.
    FailGet,
    /// Another writer overwrites the key just before this PUT.
    WriteBeforePut(Bytes),
}

/// Storage wrapper for ledger fault tests: one-shot faults, HEAD metadata
/// that reports chosen keys as idle for a chosen time, and seeded yields
/// before every operation so concurrent futures interleave at each storage
/// call.
struct LedgerFaultBackend {
    inner: Arc<dyn StorageBackend>,
    faults: std::sync::Mutex<Vec<(Fault, String)>>,
    aged: std::sync::Mutex<Vec<(String, chrono::Duration)>>,
    schedule: AtomicU64,
    creates: std::sync::Mutex<BTreeMap<String, usize>>,
}

impl std::fmt::Debug for LedgerFaultBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LedgerFaultBackend").finish_non_exhaustive()
    }
}

impl LedgerFaultBackend {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            faults: std::sync::Mutex::new(Vec::new()),
            aged: std::sync::Mutex::new(Vec::new()),
            schedule: AtomicU64::new(0),
            creates: std::sync::Mutex::new(BTreeMap::new()),
        }
    }

    fn inject(&self, fault: Fault, suffix: &str) {
        self.faults
            .lock()
            .expect("fault lock")
            .push((fault, suffix.to_string()));
    }

    /// Reports every key containing `fragment` as last modified an hour ago,
    /// past both abandonment bounds.
    fn age_heads(&self, fragment: &str) {
        self.age_heads_by(fragment, chrono::Duration::hours(1));
    }

    /// Reports every key containing `fragment` as last modified `idle` ago.
    /// The first matching registration wins.
    fn age_heads_by(&self, fragment: &str, idle: chrono::Duration) {
        self.aged
            .lock()
            .expect("aged lock")
            .push((fragment.to_string(), idle));
    }

    /// Yields a seed-dependent number of times before each later operation.
    fn interleave(&self, seed: u64) {
        self.schedule.store(seed, Ordering::SeqCst);
    }

    /// Successful writes to keys ending with `suffix`.
    fn creates(&self, suffix: &str) -> usize {
        self.creates
            .lock()
            .expect("creates lock")
            .iter()
            .filter(|(path, _)| path.ends_with(suffix))
            .map(|(_, count)| count)
            .sum()
    }

    fn take_fault(&self, path: &str, applies: impl Fn(&Fault) -> bool) -> Option<Fault> {
        let mut faults = self.faults.lock().expect("fault lock");
        let index = faults
            .iter()
            .position(|(fault, suffix)| path.ends_with(suffix.as_str()) && applies(fault))?;
        Some(faults.remove(index).0)
    }

    async fn step(&self) {
        let Ok(previous) =
            self.schedule
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |state| {
                    (state != 0).then(|| {
                        let mut next = state;
                        next ^= next << 13;
                        next ^= next >> 7;
                        next ^= next << 17;
                        next
                    })
                })
        else {
            return;
        };
        for _ in 0..(previous % 4) {
            tokio::task::yield_now().await;
        }
    }

    fn injected(path: &str) -> arco_core::Error {
        arco_core::Error::Storage {
            message: format!("injected storage fault: {path}"),
            source: None,
        }
    }

    fn record_create(&self, path: &str, result: &WriteResult) {
        if matches!(result, WriteResult::Success { .. }) {
            *self
                .creates
                .lock()
                .expect("creates lock")
                .entry(path.to_string())
                .or_insert(0) += 1;
        }
    }
}

#[async_trait]
impl StorageBackend for LedgerFaultBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.step().await;
        if self
            .take_fault(path, |fault| matches!(fault, Fault::FailGet))
            .is_some()
        {
            return Err(Self::injected(path));
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.step().await;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.step().await;
        match self.take_fault(path, |fault| {
            matches!(
                fault,
                Fault::FailPut | Fault::LandThenFailPut | Fault::WriteBeforePut(_)
            )
        }) {
            Some(Fault::FailPut) => return Err(Self::injected(path)),
            Some(Fault::LandThenFailPut) => {
                let result = self.inner.put(path, data, precondition).await?;
                self.record_create(path, &result);
                return Err(Self::injected(path));
            }
            Some(Fault::WriteBeforePut(other)) => {
                self.inner.put(path, other, WritePrecondition::None).await?;
            }
            _ => {}
        }
        let result = self.inner.put(path, data, precondition).await?;
        self.record_create(path, &result);
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.step().await;
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.step().await;
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.step().await;
        if self
            .take_fault(path, |fault| matches!(fault, Fault::FailHead))
            .is_some()
        {
            return Err(Self::injected(path));
        }
        let mut meta = self.inner.head(path).await?;
        let idle = self
            .aged
            .lock()
            .expect("aged lock")
            .iter()
            .find(|(fragment, _)| path.contains(fragment.as_str()))
            .map(|(_, idle)| *idle);
        if let (Some(idle), Some(meta)) = (idle, meta.as_mut()) {
            meta.last_modified = Some(chrono::Utc::now() - idle);
        }
        Ok(meta)
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn watermark_at(event_id: &str, sequence: u64) -> MetastoreLedgerWatermark {
    MetastoreLedgerWatermark {
        event_id: event_id.to_string(),
        sequence,
    }
}

async fn reserve_metastore_sequence(
    storage: &ScopedStorage,
    sequence: u64,
    event_id: &str,
) -> Result<()> {
    storage
        .put_raw(
            &format!("ledger/metastore-sequences/{sequence:020}.event_id"),
            Bytes::copy_from_slice(event_id.as_bytes()),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    Ok(())
}

async fn write_pending_watermark(
    storage: &ScopedStorage,
    event_id: &str,
    sequence: u64,
) -> Result<()> {
    let pending =
        serde_json::to_vec_pretty(&watermark_at(event_id, sequence)).expect("pending serializes");
    storage
        .put_raw(
            PENDING_WATERMARK,
            Bytes::from(pending),
            WritePrecondition::None,
        )
        .await?;
    Ok(())
}

async fn read_ledger_json(storage: &ScopedStorage, path: &str) -> Result<serde_json::Value> {
    let bytes = storage.get_raw(path).await?;
    Ok(serde_json::from_slice(&bytes).expect("ledger object is JSON"))
}

async fn read_durable_watermark(storage: &ScopedStorage) -> Result<MetastoreLedgerWatermark> {
    let bytes = storage
        .get_raw("ledger/metastore-latest/watermark.json")
        .await?;
    Ok(serde_json::from_slice(&bytes).expect("watermark marker parses"))
}

async fn read_pending_watermark(storage: &ScopedStorage) -> Result<MetastoreLedgerWatermark> {
    let bytes = storage.get_raw(PENDING_WATERMARK).await?;
    Ok(serde_json::from_slice(&bytes).expect("pending marker parses"))
}

fn assert_append_aborted(object: &serde_json::Value, event_id: &str, sequence: u64) {
    assert_eq!(
        object["mutation"],
        serde_json::json!({ "kind": "append_aborted" }),
        "unexpected slot object: {object}"
    );
    assert_eq!(
        object["event_id"], event_id,
        "unexpected slot object: {object}"
    );
    assert_eq!(
        object["sequence"], sequence,
        "unexpected slot object: {object}"
    );
    assert_eq!(
        object["scope"],
        serde_json::json!({
            "tenant_id": "tenant1",
            "workspace_id": "workspace1",
            "metastore_id": "workspace1",
        }),
        "an abort carries the storage root's scope: {object}"
    );
}

fn assert_append_was_aborted(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::PreconditionFailed { message }
                if message == "metastore append was aborted before its event landed"
        ),
        "unexpected aborted-append error: {err:?}"
    );
}

fn assert_already_reserved(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::PreconditionFailed { message } if message.ends_with("is already reserved")
        ),
        "unexpected reservation error: {err:?}"
    );
}

fn storage_governance_projection_bytes_with_external_url(url: &str) -> Result<Bytes> {
    let events = scoped_storage_governance_events_for_scope(
        &test_scope(),
        "workspace1",
        url,
        "gs://bucket/managed/",
    );
    let state = replay_events(events.iter())?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    projection
        .file(STORAGE_GOVERNANCE_PROJECTION)
        .expect("storage-governance projection")
        .write_parquet()
}

fn storage_governance_events() -> Vec<MetastoreEvent> {
    vec![
        MetastoreEvent::new(
            "event_001",
            1,
            MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                credential_id: "cred_01".to_string(),
                name: "lakehouse-prod".to_string(),
                cloud: "gcs".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_000,
                properties: sensitive_properties(),
                secret_material_ref: None,
                encrypted_payload: None,
            }),
        ),
        MetastoreEvent::new(
            "event_002",
            2,
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: "loc_orders".to_string(),
                name: "orders".to_string(),
                url: "gs://bucket/warehouse/orders/".to_string(),
                credential_id: "cred_01".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_001,
                properties: sensitive_properties(),
            }),
        ),
        MetastoreEvent::new(
            "event_003",
            3,
            MetastoreMutation::ManagedRootUpserted(ManagedRootRecord {
                root_id: "root_main".to_string(),
                name: "main".to_string(),
                workspace_id: "workspace1".to_string(),
                url: "gs://bucket/managed/".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_002,
                properties: sensitive_properties(),
            }),
        ),
        MetastoreEvent::new(
            "event_004",
            4,
            MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
                binding_id: "binding_orders".to_string(),
                workspace_id: "workspace1".to_string(),
                object_id: "loc_orders".to_string(),
                object_type: "EXTERNAL_LOCATION".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_003,
                properties: sensitive_properties(),
            }),
        ),
    ]
}

fn scoped_storage_governance_events(scope: &ControlPlaneScope) -> Vec<MetastoreEvent> {
    storage_governance_events()
        .into_iter()
        .map(|event| {
            MetastoreEvent::new_scoped(scope, event.event_id, event.sequence, event.mutation)
        })
        .collect()
}

fn scoped_storage_governance_events_for_scope(
    scope: &ControlPlaneScope,
    workspace_id: &str,
    external_url: &str,
    managed_url: &str,
) -> Vec<MetastoreEvent> {
    vec![
        MetastoreEvent::new_scoped(
            scope,
            "event_001",
            1,
            MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                credential_id: "cred_01".to_string(),
                name: "lakehouse-prod".to_string(),
                cloud: "gcs".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_000,
                properties: sensitive_properties(),
                secret_material_ref: None,
                encrypted_payload: None,
            }),
        ),
        MetastoreEvent::new_scoped(
            scope,
            "event_002",
            2,
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: "loc_orders".to_string(),
                name: "orders".to_string(),
                url: external_url.to_string(),
                credential_id: "cred_01".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_001,
                properties: sensitive_properties(),
            }),
        ),
        MetastoreEvent::new_scoped(
            scope,
            "event_003",
            3,
            MetastoreMutation::ManagedRootUpserted(ManagedRootRecord {
                root_id: "root_main".to_string(),
                name: "main".to_string(),
                workspace_id: workspace_id.to_string(),
                url: managed_url.to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_002,
                properties: sensitive_properties(),
            }),
        ),
        MetastoreEvent::new_scoped(
            scope,
            "event_004",
            4,
            MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
                binding_id: "binding_orders".to_string(),
                workspace_id: workspace_id.to_string(),
                object_id: "loc_orders".to_string(),
                object_type: "EXTERNAL_LOCATION".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_003,
                properties: sensitive_properties(),
            }),
        ),
    ]
}

async fn publish_storage_governance_projection(
    storage: &ScopedStorage,
    events: Vec<MetastoreEvent>,
) -> Result<arco_catalog::metastore::publish::MetastoreProjectionManifest> {
    let ledger = MetastoreLedger::new(storage.clone())?;
    for event in events {
        ledger.append_event(&event).await?;
    }
    let state = ledger.replay().await?;
    let projection = build_projection_set(&state, &ProjectionRegistry::default(), "event_004")?;
    publish_metastore_projection_set(storage, &projection, 4).await
}

fn test_scope() -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias("tenant1", "workspace1").expect("test scope")
}

async fn write_metastore_event_without_projection_sidecar(
    storage: &ScopedStorage,
    event: &MetastoreEvent,
) -> Result<()> {
    let event_bytes = serde_json::to_vec_pretty(event).expect("event should serialize");
    storage
        .put_raw(
            &format!("ledger/metastore/{}.json", event.event_id),
            Bytes::from(event_bytes),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    storage
        .put_raw(
            &format!("ledger/metastore-sequences/{:020}.event_id", event.sequence),
            Bytes::copy_from_slice(event.event_id.as_bytes()),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let latest = MetastoreLedgerWatermark {
        event_id: event.event_id.clone(),
        sequence: event.sequence,
    };
    let latest_bytes = serde_json::to_vec_pretty(&latest).expect("latest watermark serializes");
    storage
        .put_raw(
            "ledger/metastore-latest/watermark.json",
            Bytes::from(latest_bytes),
            WritePrecondition::None,
        )
        .await?;
    Ok(())
}

async fn write_metastore_event_with_pending_watermark(
    storage: &ScopedStorage,
    event: &MetastoreEvent,
) -> Result<()> {
    let event_bytes = serde_json::to_vec_pretty(event).expect("event should serialize");
    storage
        .put_raw(
            &format!("ledger/metastore/{}.json", event.event_id),
            Bytes::from(event_bytes),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    storage
        .put_raw(
            &format!("ledger/metastore-sequences/{:020}.event_id", event.sequence),
            Bytes::copy_from_slice(event.event_id.as_bytes()),
            WritePrecondition::DoesNotExist,
        )
        .await?;
    let pending = MetastoreLedgerWatermark {
        event_id: event.event_id.clone(),
        sequence: event.sequence,
    };
    let pending_bytes = serde_json::to_vec_pretty(&pending).expect("pending watermark serializes");
    storage
        .put_raw(
            "ledger/metastore-latest/pending.json",
            Bytes::from(pending_bytes),
            WritePrecondition::None,
        )
        .await?;
    Ok(())
}

fn assert_latest_watermark_pending(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::InvariantViolation { message }
                if message == "metastore latest watermark update is pending"
        ),
        "unexpected latest watermark pending error: {err:?}"
    );
}

fn assert_projection_stale(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::RequestFailed {
                http_status: 503,
                message
            } if message == "storage_governance_projection_stale"
        ),
        "unexpected projection freshness error: {err:?}"
    );
}

fn assert_projection_missing(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::RequestFailed {
                http_status: 503,
                message
            } if message == "storage_governance_projection_missing"
        ),
        "unexpected projection missing error: {err:?}"
    );
}

fn assert_projection_unavailable(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::RequestFailed {
                http_status: 503,
                message
            } if message == "storage_governance_projection_unavailable"
        ),
        "unexpected projection availability error: {err:?}"
    );
}

fn assert_projection_unsupported(err: CatalogError) {
    assert!(
        matches!(
            &err,
            CatalogError::RequestFailed {
                http_status: 503,
                message
            } if message == "storage_governance_projection_unsupported"
        ),
        "unexpected projection support error: {err:?}"
    );
}

fn storage_governance_snapshot_path(sequence: u64) -> String {
    format!("snapshots/metastore/v{sequence}/{STORAGE_GOVERNANCE_PROJECTION}")
}

fn scoped_storage_credential_event(
    scope: &ControlPlaneScope,
    event_id: &str,
    sequence: u64,
    credential_id: &str,
) -> MetastoreEvent {
    MetastoreEvent::new_scoped(
        scope,
        event_id,
        sequence,
        MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
            credential_id: credential_id.to_string(),
            name: format!("{credential_id}-name"),
            cloud: "gcs".to_string(),
            owner: "owner".to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1_800_000_000_000 + i64::try_from(sequence).expect("sequence fits"),
            properties: BTreeMap::new(),
            secret_material_ref: None,
            encrypted_payload: None,
        }),
    )
}

fn scoped_principal_event(
    scope: &ControlPlaneScope,
    event_id: &str,
    sequence: u64,
    principal_id: &str,
) -> MetastoreEvent {
    MetastoreEvent::new_scoped(
        scope,
        event_id,
        sequence,
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal_id.to_string(),
            name: format!("{principal_id}@example.com"),
            principal_kind: PrincipalKind::User,
            owner: "metastore-admin".to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1_800_000_000_000 + i64::try_from(sequence).expect("sequence fits"),
            properties: BTreeMap::new(),
        }),
    )
}

fn sample_events() -> Vec<MetastoreEvent> {
    vec![
        MetastoreEvent::new(
            "event_001",
            1,
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: "principal_01".to_string(),
                name: "alice@example.com".to_string(),
                principal_kind: PrincipalKind::User,
                owner: "metastore-admin".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_000,
                properties: sensitive_properties(),
            }),
        ),
        MetastoreEvent::new(
            "event_002",
            2,
            MetastoreMutation::GrantUpserted(GrantRecord {
                grant_id: "grant_01".to_string(),
                object_id: "table_01".to_string(),
                object_type: "TABLE".to_string(),
                principal_id: "principal_01".to_string(),
                privilege: "SELECT".to_string(),
                owner: "metastore-admin".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_001,
                properties: sensitive_properties(),
                identity_cut: None,
            }),
        ),
        MetastoreEvent::new(
            "event_003",
            3,
            MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
                credential_id: "cred_01".to_string(),
                name: "lakehouse-prod".to_string(),
                cloud: "aws".to_string(),
                owner: "group:data-platform".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_002,
                properties: sensitive_properties(),
                secret_material_ref: None,
                encrypted_payload: None,
            }),
        ),
    ]
}

fn sensitive_properties() -> BTreeMap<String, String> {
    BTreeMap::from([("api_token".to_string(), "secret-token".to_string())])
}
