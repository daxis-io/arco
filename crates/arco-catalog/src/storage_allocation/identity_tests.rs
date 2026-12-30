//! Fenced provisioning, interrupted retries and live checks for tenant identity.

use super::*;
use crate::state_store::indexed_capture::test_support::Backend;

// This setup key predates the retry window for ordinary commands.
const SETUP: Uuid = Uuid::from_u128(0x018f0000_0000_7000_8000_00000000000a);
const OTHER: Uuid = Uuid::from_u128(0x018f0000_0000_7000_8000_00000000000b);
const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

#[derive(Default)]
struct Fixture {
    registry: Arc<Backend>,
    data: Arc<Backend>,
}

impl Fixture {
    fn owner(&self, setup: Uuid, digest: &str) -> TenantIdentityProvisioner {
        TenantIdentityProvisioner::new(
            self.registry.clone(),
            self.data.clone(),
            "acme",
            "bucket",
            setup,
            digest,
        )
        .unwrap()
    }

    fn setup(&self) -> TenantIdentityProvisioner {
        self.owner(SETUP, DIGEST)
    }

    async fn discover(&self) -> Result<AllocatedTenantIdentity> {
        TenantIdentityProvisioner::open_ready(
            self.registry.clone(),
            self.data.clone(),
            "acme",
            "bucket",
        )
        .await
    }

    async fn reject_other_setups(&self) {
        for owner in [
            self.owner(OTHER, DIGEST),
            self.owner(SETUP, &"0".repeat(64)),
        ] {
            assert!(owner.provision().await.is_err());
            assert!(owner.open().await.is_err());
        }
    }
}

#[tokio::test]
async fn interrupted_setup_resumes_only_the_reserved_request_even_at_revision_zero() {
    let f = Fixture::default();
    let owner = f.setup();
    let registry = &owner.0.registry;
    let data = &owner.0.catalog;
    // Lose the acknowledgement of each transition in turn. Every retry
    // uses a new process-local owner, including after the first HEAD landed.
    f.registry.lose(ALLOCATION_RECORD, true);
    assert!(owner.provision().await.is_err());
    let pending = registry.get_raw(ALLOCATION_RECORD).await.unwrap();
    assert!(!decode(&pending).unwrap().ready);
    assert!(data.head_raw(IDENTITY_CLAIM).await.unwrap().is_none());
    assert!(f.discover().await.is_err());
    f.reject_other_setups().await;

    f.data.lose(IDENTITY_CLAIM, true);
    assert!(f.setup().provision().await.is_err());
    assert_eq!(data.get_raw(IDENTITY_CLAIM).await.unwrap(), pending);
    assert!(data.head_raw(INDEXED_HEAD).await.unwrap().is_none());
    assert!(f.discover().await.is_err());
    f.reject_other_setups().await;

    f.data.lose(INDEXED_HEAD, true);
    assert!(f.setup().provision().await.is_err());
    let first_head = data.get_raw(INDEXED_HEAD).await.unwrap();
    assert!(f.discover().await.is_err());
    f.reject_other_setups().await;

    f.registry.lose(ALLOCATION_RECORD, true);
    assert!(f.setup().provision().await.is_err());
    let ready = registry.get_raw(ALLOCATION_RECORD).await.unwrap();
    assert!(decode(&ready).unwrap().ready);
    assert!(verify_ready_claim(&ready, &pending).is_err());
    f.reject_other_setups().await;
    f.setup().provision().await.unwrap();
    let allocated = f.discover().await.unwrap();
    assert_eq!(allocated.tenant_id(), "acme");
    assert_eq!(allocated.operation_id(), SETUP);
    assert_eq!(allocated.setup_digest(), DIGEST);
    let current = allocated.authority().capture_current().await.unwrap();
    assert_eq!(current.token().revision(), 0);
    assert_eq!(data.get_raw(INDEXED_HEAD).await.unwrap(), first_head);
    assert_eq!(registry.get_raw(ALLOCATION_RECORD).await.unwrap(), ready);
}

#[tokio::test]
async fn missing_ready_evidence_is_never_recreated() {
    for path in [ALLOCATION_RECORD, IDENTITY_CLAIM, INDEXED_HEAD] {
        let f = Fixture::default();
        let owner = f.setup();
        owner.provision().await.unwrap();
        let live = f.discover().await.unwrap();
        let storage = if path == ALLOCATION_RECORD {
            &owner.0.registry
        } else {
            &owner.0.catalog
        };
        storage.delete(path).await.unwrap();
        assert!(live.authority().capture_current().await.is_err());
        assert!(live.authority().initialize_empty().await.is_err());
        assert!(f.discover().await.is_err());
        assert!(f.setup().open().await.is_err());
        assert!(f.setup().provision().await.is_err());
        assert!(storage.head_raw(path).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn evidence_changed_after_pin_blocks_publication_and_further_reads() {
    for path in [ALLOCATION_RECORD, IDENTITY_CLAIM] {
        let f = Fixture::default();
        let owner = f.setup();
        owner.provision().await.unwrap();
        let live = f.setup().open().await.unwrap();
        let mut txn = live.authority().begin_points().await.unwrap();
        txn.put("principal/alice", vec![1]).await.unwrap();

        let storage = if path == ALLOCATION_RECORD {
            &owner.0.registry
        } else {
            &owner.0.catalog
        };
        let (mut record, _) = read(storage, path).await.unwrap();
        record.allocation = f.owner(SETUP, &"f".repeat(64)).0.allocation;
        storage
            .put_raw(path, encode(&record).unwrap(), WritePrecondition::None)
            .await
            .unwrap();
        let (result, work) = txn.publish_tracked().await;
        assert!(matches!(result, Err(arco_indexed_state::Error::Storage(_))));
        assert_eq!(work.put_attempts, 0);
        assert!(live.authority().capture_current().await.is_err());
        assert!(f.discover().await.is_err());
        assert!(f.setup().provision().await.is_err());
    }
}

#[tokio::test]
async fn discovery_binds_tenant_bucket_and_physical_head() {
    let f = Fixture::default();
    let owner = f.setup();
    owner.provision().await.unwrap();
    assert!(
        TenantIdentityProvisioner::open_ready(
            f.registry.clone(),
            f.data.clone(),
            "acme",
            "another"
        )
        .await
        .is_err()
    );
    let other = TenantIdentityProvisioner::new(
        f.registry.clone(),
        f.data.clone(),
        "other",
        "bucket",
        SETUP,
        DIGEST,
    )
    .unwrap();
    for (from, to, path) in [
        (&owner.0.registry, &other.0.registry, ALLOCATION_RECORD),
        (&owner.0.catalog, &other.0.catalog, IDENTITY_CLAIM),
        (&owner.0.catalog, &other.0.catalog, INDEXED_HEAD),
    ] {
        to.put_raw(
            path,
            from.get_raw(path).await.unwrap(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    }
    assert!(
        TenantIdentityProvisioner::open_ready(
            f.registry.clone(),
            f.data.clone(),
            "other",
            "bucket"
        )
        .await
        .is_err()
    );
    assert!(other.provision().await.is_err());
    // Even after rewriting both copied records, the first tenant's HEAD
    // still cannot serve as another tenant's root.
    for (storage, path) in [
        (&other.0.registry, ALLOCATION_RECORD),
        (&other.0.catalog, IDENTITY_CLAIM),
    ] {
        let (mut record, _) = read(storage, path).await.unwrap();
        record.allocation = other.0.allocation.clone();
        storage
            .put_raw(path, encode(&record).unwrap(), WritePrecondition::None)
            .await
            .unwrap();
    }
    assert!(other.open().await.is_err());
    assert!(f.discover().await.is_ok());
}

#[tokio::test]
async fn discovery_refuses_noncanonical_or_wrong_version_evidence() {
    let f = Fixture::default();
    let owner = f.setup();
    owner.provision().await.unwrap();
    let ready = owner.0.registry.get_raw(ALLOCATION_RECORD).await.unwrap();
    let wire: serde_json::Value = serde_json::from_slice(&ready).unwrap();
    assert_eq!(wire["version"], 5);
    for (field, bad) in [
        ("operation_id", SETUP.to_string().to_uppercase()),
        ("operation_id", Uuid::new_v4().to_string()),
        ("setup_digest", DIGEST.to_uppercase()),
        ("setup_digest", "a".repeat(63)),
        ("setup_digest", "g".repeat(64)),
        ("workspace", "acme".into()),
    ] {
        let mut malformed = wire.clone();
        malformed["allocation"][field] = bad.into();
        assert!(decode(&serde_json::to_vec(&malformed).unwrap()).is_err());
    }
    for (field, bad) in [
        ("layout", serde_json::Value::Null),
        ("version", 3.into()),
        (
            "authorization",
            serde_json::json!({"generation":1, "restore_operation_id":OTHER}),
        ),
    ] {
        let mut malformed = wire.clone();
        malformed[field] = bad;
        assert!(decode(&serde_json::to_vec(&malformed).unwrap()).is_err());
    }
}

#[tokio::test]
async fn conflicting_legacy_identity_authorities_block_reservation_and_open() {
    for domain in ["principals", "identity"] {
        let f = Fixture::default();
        let owner = f.setup();
        let marker =
            crate::state_store::control_mvp::ControlMvpPaths::new(domain).current_pointer();
        let data = &owner.0.catalog;
        data.put_raw(
            &marker,
            Bytes::from_static(b"legacy"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
        assert!(owner.provision().await.is_err());
        assert!(
            owner
                .0
                .registry
                .head_raw(ALLOCATION_RECORD)
                .await
                .unwrap()
                .is_none()
        );
        data.delete(&marker).await.unwrap();
        owner.provision().await.unwrap();
        data.put_raw(
            &marker,
            Bytes::from_static(b"legacy"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
        assert!(f.discover().await.is_err());
        assert!(owner.provision().await.is_err());
    }
}

#[tokio::test]
async fn checked_pin_costs_one_registry_one_claim_and_one_head_even_with_packed_rows() {
    let f = Fixture::default();
    f.setup().provision().await.unwrap();
    let live = f.discover().await.unwrap();
    let mut txn = live.authority().begin_points().await.unwrap();
    txn.put("principal/alice", vec![1]).await.unwrap();
    txn.publish().await.unwrap();
    for packed in [false, true] {
        if packed {
            live.authority().pack_with_checkpoint().await.unwrap();
        }
        let fresh = f.discover().await.unwrap();
        for warm in [false, true] {
            f.registry.counts.reset();
            f.data.counts.reset();
            let mut pin = fresh.authority().capture_current().await.unwrap();
            assert_eq!(
                pin.get_many(&["principal/alice"]).await.unwrap(),
                vec![Some(vec![1])]
            );
            let [bounded, ranges, get, head, put, ..] = f.registry.counts.snapshot();
            assert_eq!([bounded, ranges, get, head, put], [1, 0, 0, 0, 0]);
            let [bounded, ranges, get, head, put, ..] = f.data.counts.snapshot();
            assert_eq!([bounded, get, head, put], [2, 0, 0, 0]);
            assert_eq!(ranges > 0, packed && !warm);
        }
    }
}

#[tokio::test]
async fn warm_packed_read_does_not_authorize_mutation_or_reopen_when_pack_is_unavailable() {
    let f = Fixture::default();
    f.setup().provision().await.unwrap();
    let live = f.discover().await.unwrap();
    let mut txn = live.authority().begin_points().await.unwrap();
    txn.put("principal/alice", vec![1]).await.unwrap();
    txn.publish().await.unwrap();
    live.authority().pack().await.unwrap();

    let fresh = f.discover().await.unwrap();
    let mut pin = fresh.authority().capture_current().await.unwrap();
    pin.get_many(&["principal/alice"]).await.unwrap();
    let mut txn = fresh.authority().begin_points().await.unwrap();
    txn.put("principal/alice", vec![2]).await.unwrap();
    f.data
        .fail_range
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut warm = fresh.authority().capture_current().await.unwrap();
    assert_eq!(
        warm.get_many(&["principal/alice"]).await.unwrap(),
        vec![Some(vec![1])]
    );
    let (result, work) = txn.publish_tracked().await;
    assert!(matches!(result, Err(arco_indexed_state::Error::Storage(_))));
    assert_eq!(work.put_attempts, 0);
    assert!(f.discover().await.is_err());
}

#[tokio::test]
async fn pending_registry_cannot_reenroll_detached_or_advanced_state() {
    for detached in [false, true] {
        let f = Fixture::default();
        let owner = f.setup();
        owner.provision().await.unwrap();
        let data = &owner.0.catalog;
        let pending = data.get_raw(IDENTITY_CLAIM).await.unwrap();
        if detached {
            data.delete(IDENTITY_CLAIM).await.unwrap();
        } else {
            let live = f.discover().await.unwrap();
            let mut txn = live.authority().begin_points().await.unwrap();
            txn.put("principal/alice", vec![1]).await.unwrap();
            txn.publish().await.unwrap();
        }
        let original = data.get_raw(INDEXED_HEAD).await.unwrap();
        owner
            .0
            .registry
            .put_raw(ALLOCATION_RECORD, pending.clone(), WritePrecondition::None)
            .await
            .unwrap();
        assert!(f.setup().provision().await.is_err());
        assert_eq!(
            owner.0.registry.get_raw(ALLOCATION_RECORD).await.unwrap(),
            pending
        );
        assert_eq!(
            data.head_raw(IDENTITY_CLAIM).await.unwrap().is_none(),
            detached
        );
        assert_eq!(data.get_raw(INDEXED_HEAD).await.unwrap(), original);
    }
}

#[tokio::test]
async fn serving_pairs_only_the_same_data_and_registry_handles() {
    let f = Fixture::default();
    let scope = ControlPlaneScope::new("acme", "demo", "demo").unwrap();
    f.setup().provision().await.unwrap();
    let root = f.discover().await.unwrap();
    let catalog = |registry, data| {
        CatalogStorageProvisioner::new_indexed_metastore(registry, data, &scope, "bucket", OTHER)
            .unwrap()
    };
    catalog(f.registry.clone(), f.data.clone())
        .provision()
        .await
        .unwrap();
    let open = async |registry, data| {
        catalog(registry, data)
            .open_indexed_root(true)
            .await
            .unwrap()
            .2
    };
    let reads = open(f.registry.clone(), f.data.clone()).await;
    assert!(reads.paired(&root));

    // Even byte-identical registry evidence cannot pair a different backend.
    let detached = Fixture::default();
    let source = catalog(f.registry.clone(), f.data.clone());
    let alternate = catalog(detached.registry.clone(), f.data.clone());
    alternate
        .registry
        .put_raw(
            ALLOCATION_RECORD,
            source.registry.get_raw(ALLOCATION_RECORD).await.unwrap(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let unrelated = open(detached.registry.clone(), f.data.clone()).await;
    assert!(!unrelated.paired(&root));
}
