use super::*;
use arco_catalog::storage_allocation::{MAX_RECORD_BYTES, verify_ready_claim};
use serde_json::{Value, json};
use uuid::Uuid;

struct Fixture {
    registry: Arc<ObservedBackend>,
    data: Arc<ObservedBackend>,
    allocation: CatalogAllocation,
}

impl Fixture {
    async fn provisioned() -> Self {
        Self::provisioned_with_bucket("s3://catalog".into()).await
    }

    async fn provisioned_with_bucket(storage_bucket: String) -> Self {
        let fixture = Self {
            registry: Arc::new(ObservedBackend::default()),
            data: Arc::new(ObservedBackend::default()),
            allocation: CatalogAllocation {
                tenant: "acme".into(),
                workspace: "production".into(),
                storage_bucket,
                operation_id: Uuid::from_u128(1),
                adopt_existing: false,
            },
        };
        fixture.owner().provision().await.unwrap();
        fixture
    }

    fn owner(&self) -> CatalogStorageProvisioner {
        CatalogStorageProvisioner::new(
            self.registry.clone(),
            self.data.clone(),
            self.allocation.clone(),
        )
        .unwrap()
    }

    async fn registry_version(&self) -> String {
        self.registry.head(REGISTRY).await.unwrap().unwrap().version
    }

    async fn replace_registry(&self, body: Bytes) {
        self.registry
            .put(REGISTRY, body, WritePrecondition::None)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn applied_lost_ack_and_same_operation_restart_keep_one_advance() {
    let fixture = Fixture::provisioned().await;
    let claim = fixture.data.get(CLAIM).await.unwrap();
    let legacy = fixture.registry.get(REGISTRY).await.unwrap();
    let allocation = r#"{"tenant":"acme","workspace":"production","storage_bucket":"s3://catalog","operation_id":"00000000-0000-0000-0000-000000000001","adopt_existing":false}"#;
    assert_eq!(
        claim.as_ref(),
        format!(r#"{{"version":1,"allocation":{allocation},"ready":false}}"#).as_bytes()
    );
    assert_eq!(
        legacy.as_ref(),
        format!(r#"{{"version":1,"allocation":{allocation},"ready":true}}"#).as_bytes()
    );
    assert_eq!(
        verify_ready_claim(&legacy, &claim).unwrap(),
        fixture.allocation
    );

    let operation = Uuid::from_u128(2);
    *fixture.registry.lost_response_path.lock().unwrap() = Some(REGISTRY.into());
    assert_eq!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .unwrap(),
        1
    );
    let version = fixture.registry_version().await;
    assert_eq!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .unwrap(),
        1
    );
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 1)
            .await
            .is_err()
    );
    assert_eq!(fixture.registry_version().await, version);

    let ready = fixture.registry.get(REGISTRY).await.unwrap();
    assert_eq!(fixture.data.get(CLAIM).await.unwrap(), claim);
    assert_eq!(
        verify_ready_claim(&ready, &claim).unwrap(),
        fixture.allocation
    );
    let record: Value = serde_json::from_slice(&ready).unwrap();
    assert_eq!(record["version"], 4);
    assert_eq!(
        record["authorization"],
        json!({"generation": 1, "restore_operation_id": operation})
    );
}

#[tokio::test]
async fn applied_cas_with_failed_confirmation_read_reconciles_after_restart() {
    let fixture = Fixture::provisioned().await;
    let operation = Uuid::from_u128(2);
    let predecessor = fixture.registry_version().await;
    let writes = fixture.registry.writes.load(Ordering::SeqCst);
    fixture
        .registry
        .restore_writes
        .lock()
        .unwrap()
        .push_back(WriteFault::ApplyThenReadUnavailable);

    let result = fixture.owner().advance_authorization(operation, 0).await;
    assert!(matches!(
        result,
        Err(Error::Storage { message, .. }) if message.contains("reconcile_restore_advance")
    ));
    assert!(fixture.registry.unavailable.swap(false, Ordering::SeqCst));
    let committed = fixture.registry_version().await;
    assert_ne!(committed, predecessor);
    assert_eq!(fixture.registry.writes.load(Ordering::SeqCst) - writes, 1);

    assert_eq!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .unwrap(),
        1
    );
    assert_eq!(fixture.registry_version().await, committed);
    assert_eq!(fixture.registry.writes.load(Ordering::SeqCst) - writes, 1);
}

#[tokio::test]
async fn under_limit_legacy_allocation_refuses_an_oversized_successor() {
    // The library accepts an opaque bucket reference with a synthetic backend.
    let small = Fixture::provisioned().await;
    let legacy_size = small.registry.get(REGISTRY).await.unwrap().len();
    let padding = "a".repeat(MAX_RECORD_BYTES - legacy_size - 1);
    let fixture =
        Fixture::provisioned_with_bucket(format!("{}{padding}", small.allocation.storage_bucket))
            .await;
    fixture.owner().open().await.unwrap();
    let legacy = fixture.registry.get(REGISTRY).await.unwrap();
    let claim = fixture.data.get(CLAIM).await.unwrap();
    assert_eq!(legacy.len(), MAX_RECORD_BYTES - 1);
    assert_eq!(claim.len(), MAX_RECORD_BYTES);
    let version = fixture.registry_version().await;
    let writes = fixture.registry.writes.load(Ordering::SeqCst);

    assert!(
        fixture
            .owner()
            .advance_authorization(Uuid::from_u128(2), 0)
            .await
            .is_err()
    );
    assert_eq!(fixture.registry_version().await, version);
    assert_eq!(fixture.registry.writes.load(Ordering::SeqCst), writes);
    assert_eq!(fixture.registry.get(REGISTRY).await.unwrap(), legacy);
    assert_eq!(fixture.data.get(CLAIM).await.unwrap(), claim);
}

#[tokio::test]
async fn stamped_workspace_record_fails_closed_with_the_previous_wire_contract() {
    // Workspace arm of the pre-advance decoder, including the v1 version check.
    #[allow(dead_code)]
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LegacyRecord {
        version: u32,
        allocation: CatalogAllocation,
        ready: bool,
        layout: Option<Value>,
    }
    let legacy_accepts = |bytes: &[u8]| {
        serde_json::from_slice::<LegacyRecord>(bytes)
            .is_ok_and(|record| record.version == 1 && record.layout.is_none())
    };
    let fixture = Fixture::provisioned().await;
    assert!(legacy_accepts(
        &fixture.registry.get(REGISTRY).await.unwrap()
    ));
    fixture
        .owner()
        .advance_authorization(Uuid::from_u128(2), 0)
        .await
        .unwrap();
    let stamped = fixture.registry.get(REGISTRY).await.unwrap();
    assert!(!legacy_accepts(&stamped));
    let mut stripped: Value = serde_json::from_slice(&stamped).unwrap();
    stripped.as_object_mut().unwrap().remove("authorization");
    assert!(!legacy_accepts(&serde_json::to_vec(&stripped).unwrap()));
}

#[tokio::test]
async fn unchanged_predecessor_after_timeout_and_conflict_retries_the_same_cas() {
    let fixture = Fixture::provisioned().await;
    *fixture.registry.restore_writes.lock().unwrap() =
        [WriteFault::Drop, WriteFault::Conflict].into();
    let writes = fixture.registry.writes.load(Ordering::SeqCst);
    assert_eq!(
        fixture
            .owner()
            .advance_authorization(Uuid::from_u128(2), 0)
            .await
            .unwrap(),
        1
    );
    assert_eq!(fixture.registry.writes.load(Ordering::SeqCst) - writes, 3);
}

#[tokio::test]
async fn late_landing_after_retry_budget_fails_closed_until_restart_confirms() {
    let fixture = Fixture::provisioned().await;
    let operation = Uuid::from_u128(2);
    let predecessor = fixture.registry_version().await;
    *fixture.registry.restore_writes.lock().unwrap() = [
        WriteFault::Delay,
        WriteFault::Conflict,
        WriteFault::Conflict,
    ]
    .into();
    let writes = fixture.registry.writes.load(Ordering::SeqCst);
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .is_err()
    );
    assert_eq!(fixture.registry_version().await, predecessor);
    assert_eq!(fixture.registry.writes.load(Ordering::SeqCst) - writes, 3);

    // The provider can still apply the original request after the caller stops.
    let (bytes, condition) = fixture
        .registry
        .delayed_restore
        .lock()
        .unwrap()
        .take()
        .unwrap();
    assert!(matches!(
        fixture
            .registry
            .put(REGISTRY, bytes, condition)
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    let landed = fixture.registry_version().await;
    assert_eq!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .unwrap(),
        1
    );
    assert_eq!(fixture.registry_version().await, landed);
}

#[tokio::test]
async fn distinct_operations_race_and_superseded_retry_cannot_advance() {
    let fixture = Fixture::provisioned().await;
    let first = Uuid::from_u128(2);
    let second = Uuid::from_u128(3);
    let first_owner = fixture.owner();
    let second_owner = fixture.owner();
    *fixture.registry.restore_gate.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    let (left, right) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            first_owner.advance_authorization(first, 0),
            second_owner.advance_authorization(second, 0)
        )
    })
    .await
    .unwrap();
    *fixture.registry.restore_gate.lock().unwrap() = None;
    assert_ne!(left.is_ok(), right.is_ok());
    let (winner, result) = if left.is_ok() {
        (first, left)
    } else {
        (second, right)
    };
    assert_eq!(result.unwrap(), 1);
    assert_eq!(
        fixture
            .owner()
            .advance_authorization(Uuid::from_u128(4), 1)
            .await
            .unwrap(),
        2
    );
    let version = fixture.registry_version().await;
    assert!(
        fixture
            .owner()
            .advance_authorization(winner, 0)
            .await
            .is_err()
    );
    assert_eq!(fixture.registry_version().await, version);
}

#[tokio::test]
async fn replay_rechecks_authority_after_catalog_validation() {
    let fixture = Fixture::provisioned().await;
    let operation = Uuid::from_u128(2);
    let owner = fixture.owner();
    assert_eq!(owner.advance_authorization(operation, 0).await.unwrap(), 1);

    let gate = fixture.data.hold(CLAIM);
    let mut replay = Box::pin(owner.advance_authorization(operation, 0));
    assert!(
        replay
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(gate.started.load(Ordering::SeqCst), 1);
    fixture.data.gates.lock().unwrap().remove(CLAIM);
    assert_eq!(
        fixture
            .owner()
            .advance_authorization(Uuid::from_u128(3), 1)
            .await
            .unwrap(),
        2
    );
    let latest = fixture.registry_version().await;

    gate.release.add_permits(1);
    assert!(replay.await.is_err());
    assert_eq!(fixture.registry_version().await, latest);
}

#[tokio::test]
async fn invalid_restore_authority_never_writes() {
    let fixture = Fixture::provisioned().await;
    let operation = Uuid::from_u128(2);
    let writes = fixture.registry.writes.load(Ordering::SeqCst);
    // Unstamped legacy authority has no positive generation to advance from.
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 1)
            .await
            .is_err()
    );
    assert!(
        fixture
            .owner()
            .advance_authorization(Uuid::nil(), 0)
            .await
            .is_err()
    );
    let mut wrong_allocation = fixture.allocation.clone();
    wrong_allocation.storage_bucket = "s3://other".into();
    let wrong_owner = CatalogStorageProvisioner::new(
        fixture.registry.clone(),
        fixture.data.clone(),
        wrong_allocation,
    )
    .unwrap();
    assert!(
        wrong_owner
            .advance_authorization(operation, 0)
            .await
            .is_err()
    );
    fixture.registry.unavailable.store(true, Ordering::SeqCst);
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .is_err()
    );
    fixture.registry.unavailable.store(false, Ordering::SeqCst);
    fixture.data.delete(ROOT).await.unwrap();
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .is_err()
    );
    assert_eq!(fixture.registry.writes.load(Ordering::SeqCst), writes);
}

#[tokio::test]
async fn corrupt_pending_missing_unsupported_and_overflow_authority_stay_closed() {
    let fixture = Fixture::provisioned().await;
    let legacy = fixture.registry.get(REGISTRY).await.unwrap();
    let claim = fixture.data.get(CLAIM).await.unwrap();
    let operation = Uuid::from_u128(2);
    let mut record: Value = serde_json::from_slice(&legacy).unwrap();
    record["version"] = json!(4);
    let unstamped = serde_json::to_vec(&record).unwrap();
    record["authorization"] = json!({"generation": 0, "restore_operation_id": operation});
    let zero = serde_json::to_vec(&record).unwrap();
    record["authorization"] = json!([1, operation]);
    let positional_stamp = serde_json::to_vec(&record).unwrap();
    record["authorization"] = json!({"generation": u64::MAX, "restore_operation_id": operation});
    let max = serde_json::to_vec(&record).unwrap();
    record["version"] = json!(99);
    for (bytes, from) in [
        (Bytes::from_static(b"{"), 0),
        (claim, 0),
        (unstamped.into(), 0),
        (zero.into(), 0),
        (positional_stamp.into(), 0),
        (max.into(), u64::MAX),
        (serde_json::to_vec(&record).unwrap().into(), u64::MAX - 1),
    ] {
        fixture.replace_registry(bytes).await;
        let version = fixture.registry_version().await;
        assert!(
            fixture
                .owner()
                .advance_authorization(operation, from)
                .await
                .is_err()
        );
        assert_eq!(fixture.registry_version().await, version);
    }
    fixture.registry.delete(REGISTRY).await.unwrap();
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .is_err()
    );
    assert!(fixture.registry.head(REGISTRY).await.unwrap().is_none());
    fixture.replace_registry(legacy).await;
    fixture.data.delete(CLAIM).await.unwrap();
    let version = fixture.registry_version().await;
    assert!(
        fixture
            .owner()
            .advance_authorization(operation, 0)
            .await
            .is_err()
    );
    assert_eq!(fixture.registry_version().await, version);
}
