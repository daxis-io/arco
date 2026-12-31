//! What a successful repair of an indexed metastore proves about HEAD.
use super::*;

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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
use arco_catalog::metastore::ledger::{MetastoreLedgerRepairAction, MetastoreLedgerRepairKind};
use arco_catalog::storage_allocation::CatalogStorageProvisioner;
use arco_core::MemoryBackend;
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex;
use uuid::Uuid;

const LEDGER: &str = "tenant=acme/workspace=ws/ledger/";

/// The event of the slot that [`Fixture::reserve`] leaves unresolved.
const FILLED_EVENT: &str = "/metastore/unresolved.json";
const LATEST: &str = "metastore-latest/watermark.json";

type Objects = BTreeMap<String, Bytes>;

/// The storage of the repair or of the publisher, which share their objects.
/// The ledger can be replaced by another one before the next read, or as soon as
/// a chosen object is stored.
#[derive(Default)]
struct FaultBackend {
    inner: Arc<MemoryBackend>,
    rollback: Mutex<Option<Objects>>,
    /// The end of the path of an object, and the ledger that follows its write.
    after_put: Mutex<Option<(&'static str, Objects)>>,
    /// The write in `after_put` lands and its reply is lost. The ledger is then
    /// replaced after the object was read back, not before.
    lose_reply: AtomicBool,
}

impl FaultBackend {
    async fn before_read(&self) -> arco_core::Result<()> {
        let objects = self.rollback.lock().await.take();
        if let Some(objects) = objects {
            put_back(&self.inner, &objects).await?;
        }
        Ok(())
    }

    async fn replace_after(&self, path: &str) -> arco_core::Result<()> {
        let mut armed = self.after_put.lock().await;
        let objects = armed
            .take_if(|(end, _)| path.ends_with(*end))
            .map(|(_, objects)| objects);
        drop(armed);
        if let Some(objects) = objects {
            put_back(&self.inner, &objects).await?;
        }
        Ok(())
    }

    async fn is_armed(&self) -> bool {
        self.after_put.lock().await.is_some()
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
        let bytes = self.inner.get(path).await?;
        if self.lose_reply.load(Ordering::Relaxed) && path.ends_with(FILLED_EVENT) {
            self.replace_after(path).await?;
        }
        Ok(bytes)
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
        if self.lose_reply.load(Ordering::Relaxed) && path.ends_with(FILLED_EVENT) {
            return Err(arco_core::Error::storage("injected: lost reply"));
        }
        self.replace_after(path).await?;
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

/// The write after which the ledger is replaced.
#[derive(Clone, Copy, Debug)]
enum Replaced {
    /// The filler.
    Fill,
    /// The filler, whose reply is lost and which is read back.
    LostReply,
    /// The watermark over a filler that an earlier run stored.
    Settlement,
}

/// The repair goes on with another ledger, which is whole and ends before, at or
/// after the slot that it decided.
async fn assert_replaced_ledger_fails(replaced: Replaced) -> Result<()> {
    for later_entries in [0, 1, 2, 3] {
        // The other ledger as it settled, and as a reader still has to settle it.
        for settled in [true, false] {
            let label = format!("{replaced:?}, {later_entries} later entries, settled {settled}");
            let fixture = Fixture::new().await?;
            let position = fixture.position().await?;
            let older = contents(&fixture.data.inner).await?;
            let latest = format!("{LEDGER}{LATEST}");
            let marker = older.get(&latest).context("watermark")?.clone();
            for entry in 0..later_entries {
                fixture.append(&format!("other-{entry}")).await?;
            }
            let mut other = contents(&fixture.data.inner).await?;
            if !settled {
                other.insert(latest.clone(), marker.clone());
            }
            put_back(&fixture.data.inner, &older).await?;
            fixture.reserve().await?;
            let end = match replaced {
                Replaced::Fill => FILLED_EVENT,
                Replaced::LostReply => {
                    fixture.repair.lose_reply.store(true, Ordering::Relaxed);
                    FILLED_EVENT
                }
                Replaced::Settlement => {
                    fixture.ledger.repair_slots("operator").await?;
                    let mut interrupted = contents(&fixture.data.inner).await?;
                    interrupted.insert(latest, marker);
                    put_back(&fixture.data.inner, &interrupted).await?;
                    LATEST
                }
            };
            *fixture.repair.after_put.lock().await = Some((end, other));

            let repaired = fixture.repair().await;
            assert!(!fixture.repair.is_armed().await, "{label}: not replaced");
            if repaired.is_ok() {
                bail!("{label}: success without the repaired slot");
            }
            assert_eq!(fixture.position().await?, position, "{label}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_replaced_ledger_after_a_fill_fails_the_repair() -> Result<()> {
    assert_replaced_ledger_fails(Replaced::Fill).await
}

#[tokio::test]
async fn a_replaced_ledger_after_a_fill_with_a_lost_reply_fails_the_repair() -> Result<()> {
    assert_replaced_ledger_fails(Replaced::LostReply).await
}

#[tokio::test]
async fn a_replaced_ledger_after_an_old_filler_settled_fails_the_repair() -> Result<()> {
    assert_replaced_ledger_fails(Replaced::Settlement).await
}

/// Three slots above the watermark: a committed one, a committed one that lost its
/// reservation, and a filler that an earlier run stored. The first listing of the
/// repair does not have the second slot. Returns the ledgers that end at the second
/// slot, and at the third with another event there.
async fn old_filler_after_a_lost_reservation(fixture: &Fixture) -> Result<(u64, [Objects; 2])> {
    let latest = format!("{LEDGER}{LATEST}");
    let older = contents(&fixture.data.inner).await?;
    let marker = older.get(&latest).context("watermark")?.clone();
    fixture.append("first").await?;
    fixture.append("second").await?;
    let shorter = contents(&fixture.data.inner).await?;
    fixture.append("other").await?;
    let same_length = contents(&fixture.data.inner).await?;
    put_back(&fixture.data.inner, &shorter).await?;
    let sequence = fixture.reserve().await?;
    fixture.ledger.repair_slots("operator").await?;

    let mut interrupted = contents(&fixture.data.inner).await?;
    interrupted.insert(latest, marker);
    let lost = format!("{LEDGER}metastore-sequences/{:020}.event_id", sequence - 1);
    interrupted.remove(&lost).context("reservation")?;
    put_back(&fixture.data.inner, &interrupted).await?;

    let head = fixture.ledger.inspect_head().await?;
    let listed: Vec<_> = head.slots.iter().map(|slot| slot.sequence).collect();
    assert_eq!(listed, [sequence - 2, sequence]);
    Ok((sequence, [shorter, same_length]))
}

#[tokio::test]
async fn a_shorter_ledger_after_a_restored_reservation_fails_the_repair() -> Result<()> {
    let fixture = Fixture::new().await?;
    let (_, [shorter, _]) = old_filler_after_a_lost_reservation(&fixture).await?;
    assert_replaced_after_settlement_fails(&fixture, shorter).await
}

#[tokio::test]
async fn an_equally_long_ledger_after_a_restored_reservation_fails_the_repair() -> Result<()> {
    let fixture = Fixture::new().await?;
    let (_, [_, same_length]) = old_filler_after_a_lost_reservation(&fixture).await?;
    assert_replaced_after_settlement_fails(&fixture, same_length).await
}

async fn assert_replaced_after_settlement_fails(fixture: &Fixture, other: Objects) -> Result<()> {
    let position = fixture.position().await?;
    *fixture.repair.after_put.lock().await = Some((LATEST, other));
    let repaired = fixture.repair().await;
    assert!(!fixture.repair.is_armed().await, "not replaced");
    if repaired.is_ok() {
        bail!("success without the old filler");
    }
    assert_eq!(fixture.position().await?, position);
    Ok(())
}

#[tokio::test]
async fn a_repair_publishes_an_old_filler_after_a_restored_reservation() -> Result<()> {
    let fixture = Fixture::new().await?;
    let (sequence, _) = old_filler_after_a_lost_reservation(&fixture).await?;
    assert_eq!(fixture.repair().await?, ExitCode::SUCCESS);
    assert_eq!(
        fixture.position().await?,
        Some((sequence, "unresolved".into()))
    );
    Ok(())
}

/// A lost reply alone is no reason to fail, and the report names the filler.
#[tokio::test]
async fn a_repair_records_a_filler_whose_reply_was_lost() -> Result<()> {
    let fixture = Fixture::new().await?;
    let sequence = fixture.reserve().await?;
    fixture.repair.lose_reply.store(true, Ordering::Relaxed);
    let report = fixture.ledger.repair_slots("operator").await?;
    let filled = MetastoreLedgerRepairAction {
        action: MetastoreLedgerRepairKind::Filled,
        sequence,
        event_id: "unresolved".into(),
    };
    assert!(report.actions.contains(&filled), "{report:?}");
    assert_eq!(fixture.repair().await?, ExitCode::SUCCESS);
    assert_eq!(
        fixture.position().await?,
        Some((sequence, "unresolved".into()))
    );
    Ok(())
}
