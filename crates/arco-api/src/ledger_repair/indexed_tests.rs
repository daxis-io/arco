//! What a successful repair of an indexed metastore proves about HEAD.
use super::*;

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arco_api::config::IndexedCatalogConfig;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::metastore::events::{
    LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::bootstrap::BootstrapSpec;
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_catalog::storage_allocation::CatalogStorageProvisioner;
use arco_core::MemoryBackend;
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex;
use uuid::Uuid;

const LEDGER: &str = "tenant=acme/workspace=ws/ledger/";

type Objects = BTreeMap<String, Bytes>;

/// The storage of the repair or of the publisher, which share their objects.
/// The ledger can be replaced by another one before the next read, or as soon as
/// the filler of the reserved slot is stored.
#[derive(Default)]
struct FaultBackend {
    inner: Arc<MemoryBackend>,
    rollback: Mutex<Option<Objects>>,
    after_fill: Mutex<Option<Objects>>,
}

impl FaultBackend {
    async fn before_read(&self) -> arco_core::Result<()> {
        let objects = self.rollback.lock().await.take();
        if let Some(objects) = objects {
            put_back(&self.inner, &objects).await?;
        }
        Ok(())
    }
}

async fn contents(backend: &MemoryBackend) -> arco_core::Result<Objects> {
    let mut objects = Objects::new();
    for meta in backend.list(LEDGER).await? {
        let path = meta.path.as_str().to_owned();
        let bytes = backend.get(&path).await?;
        objects.insert(path, bytes);
    }
    Ok(objects)
}

async fn put_back(backend: &MemoryBackend, objects: &Objects) -> arco_core::Result<()> {
    let current: BTreeSet<_> = contents(backend).await?.into_keys().collect();
    for path in current {
        backend.delete(&path).await?;
    }
    for (path, bytes) in objects {
        backend
            .put(path, bytes.clone(), WritePrecondition::None)
            .await?;
    }
    Ok(())
}

#[async_trait]
impl StorageBackend for FaultBackend {
    fn has_non_reusable_version_cas(&self) -> bool {
        true
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.before_read().await?;
        self.inner.get(path).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.before_read().await?;
        self.inner.get_bounded_with_meta(path, max_bytes).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.before_read().await?;
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let result = self.inner.put(path, data, precondition).await?;
        if path.ends_with("/metastore/unresolved.json") {
            let objects = self.after_fill.lock().await.take();
            if let Some(objects) = objects {
                put_back(&self.inner, &objects).await?;
            }
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.before_read().await?;
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.before_read().await?;
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

struct Fixture {
    /// The storage of the publisher.
    data: Arc<FaultBackend>,
    /// The storage of the repair.
    repair: Arc<FaultBackend>,
    storage: ScopedStorage,
    ledger: MetastoreLedger,
    publisher: PermissionPublisher,
}

impl Fixture {
    /// An indexed metastore whose HEAD covers its bootstrapped ledger.
    async fn new() -> Result<Self> {
        let data = Arc::new(FaultBackend::default());
        let registry = Arc::new(MemoryBackend::new());
        let scope = ControlPlaneScope::workspace_alias("acme", "ws")?;
        let operation_id = Uuid::new_v4();
        CatalogStorageProvisioner::new_indexed_metastore(
            registry.clone(),
            data.clone(),
            &scope,
            "s3://catalog",
            operation_id,
        )?
        .provision()
        .await?;
        let repair = Arc::new(FaultBackend {
            inner: data.inner.clone(),
            ..FaultBackend::default()
        });
        let storage = ScopedStorage::new(repair.clone(), "acme", "ws")?;
        activate_ledger_protocol(
            &storage,
            LedgerDrainAttestation {
                attested_by: "operator".into(),
                deployment_id: "d1".into(),
                statement: "writers drained".into(),
                attested_at_ms: 1,
            },
        )
        .await?;
        let indexed = ScopedStorage::new_metastore_scoped(data.inner.clone(), &scope)?;
        for root in [&storage, &indexed] {
            let marker = FormatCapabilityMarkerV1::new(
                root.scope(),
                MarkerAttestation {
                    attested_by: "operator".into(),
                    drain_attestation: "drained".into(),
                    attested_at_ms: 1,
                },
            )?;
            publish_format_marker(root, &marker).await?;
        }
        let ledger = MetastoreLedger::new(storage.clone())?.published_by_caller();
        let spec = BootstrapSpec {
            principal: "admin".into(),
            break_glass: Vec::new(),
            probe_principals: Vec::new(),
            starter_grants: Vec::new(),
            identity_cut: None,
            binding: Some(IdentityBinding::new("https://issuer.example", "sub")),
        };
        Box::pin(ledger.bootstrap_metastore(&spec, "operator", false)).await?;
        let binding = IndexedCatalogConfig {
            tenant_id: "acme".into(),
            workspace_id: "ws".into(),
            metastore_id: "ws".into(),
            registry_bucket: "s3://registry".into(),
            operation_id,
        };
        let publisher =
            PermissionPublisher::open(&binding, "s3://catalog", registry, data.clone()).await?;
        Box::pin(publisher.publish()).await?;
        Ok(Self {
            data,
            repair,
            storage,
            ledger,
            publisher,
        })
    }

    async fn append(&self, id: &str) -> Result<()> {
        let scope = ControlPlaneScope::workspace_alias("acme", "ws")?;
        let latest = self.ledger.latest_watermark().await?.context("watermark")?;
        let entry = MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: id.into(),
            name: id.into(),
            principal_kind: PrincipalKind::User,
            owner: "admin".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        });
        let sequence = latest.sequence + 1;
        self.ledger
            .append_owned(&MetastoreEvent::new_scoped(
                &scope,
                Uuid::new_v4().to_string(),
                sequence,
                entry,
            ))
            .await?;
        Ok(())
    }

    /// Reserves the next slot without an intent or an event.
    async fn reserve(&self) -> Result<u64> {
        let latest = self.ledger.latest_watermark().await?.context("watermark")?;
        let sequence = latest.sequence + 1;
        self.storage
            .put_raw(
                &format!("ledger/metastore-sequences/{sequence:020}.event_id"),
                "unresolved".into(),
                WritePrecondition::DoesNotExist,
            )
            .await?;
        Ok(sequence)
    }

    /// The position that the stored HEAD names.
    async fn position(&self) -> Result<Option<(u64, String)>> {
        let root = "tenant=acme/metastore=ws";
        let path = format!("{root}/{}", arco_indexed_state::HEAD);
        let head = self.data.inner.get(&path).await?;
        let named = arco_indexed_state::head_permissions(root, &head)?;
        Ok(named.map(|named| (named.sequence, named.event_id)))
    }

    async fn repair(&self) -> Result<ExitCode> {
        let (exit, _) = Box::pin(run_scoped(
            &self.storage,
            &CatalogAuthorityBindings::default(),
            "operator",
            Mode::Repair { metastore: None },
            Some(&self.publisher),
        ))
        .await?;
        Ok(exit)
    }
}

#[tokio::test]
async fn a_repair_publishes_the_slot_that_it_filled() -> Result<()> {
    let fixture = Fixture::new().await?;
    let sequence = fixture.reserve().await?;
    // Safe to repeat: the second run finds nothing to repair.
    for _ in 0..2 {
        assert_eq!(fixture.repair().await?, ExitCode::SUCCESS);
        assert_eq!(
            fixture.position().await?,
            Some((sequence, "unresolved".into()))
        );
    }
    Ok(())
}

/// The repaired slot is gone before the publisher first reads the ledger. HEAD
/// and what is left of the ledger agree, but not on the repaired slot.
#[tokio::test]
async fn a_rollback_before_the_first_proof_fails_the_repair() -> Result<()> {
    for later_entries in [0, 1, 2] {
        let fixture = Fixture::new().await?;
        let older = contents(&fixture.data.inner).await?;
        for entry in 0..later_entries {
            fixture.append(&format!("other-{entry}")).await?;
        }
        let rolled_back = contents(&fixture.data.inner).await?;
        put_back(&fixture.data.inner, &older).await?;
        fixture.reserve().await?;
        *fixture.data.rollback.lock().await = Some(rolled_back);

        let repaired = fixture.repair().await;
        assert!(
            fixture.data.rollback.lock().await.is_none(),
            "the publisher read nothing"
        );
        let Err(error) = repaired else {
            bail!("{later_entries} later entries: success without the repaired slot in HEAD");
        };
        assert!(
            error.to_string().contains("could not be confirmed"),
            "{error:#}"
        );
    }
    Ok(())
}

/// The ledger is replaced as soon as the filler is stored. The repair goes on
/// with the other ledger, which is whole, and ends at or after the slot.
#[tokio::test]
async fn a_replaced_ledger_after_a_fill_fails_the_repair() -> Result<()> {
    for later_entries in [0, 1, 2, 3] {
        // The other ledger as it settled, and as a reader still has to settle it.
        for settled in [true, false] {
            let fixture = Fixture::new().await?;
            let position = fixture.position().await?;
            let older = contents(&fixture.data.inner).await?;
            for entry in 0..later_entries {
                fixture.append(&format!("other-{entry}")).await?;
            }
            let mut other = contents(&fixture.data.inner).await?;
            if !settled {
                let latest = format!("{LEDGER}metastore-latest/watermark.json");
                let marker = older.get(&latest).context("watermark")?.clone();
                other.insert(latest, marker);
            }
            put_back(&fixture.data.inner, &older).await?;
            fixture.reserve().await?;
            *fixture.repair.after_fill.lock().await = Some(other);

            let repaired = fixture.repair().await;
            assert!(fixture.repair.after_fill.lock().await.is_none(), "no fill");
            if repaired.is_ok() {
                bail!("{later_entries} later entries, settled {settled}: success");
            }
            assert_eq!(fixture.position().await?, position);
        }
    }
    Ok(())
}
