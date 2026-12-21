use super::*;
use crate::metastore::ledger::protocol::{LedgerProtocolActivationV1, require_ledger_protocol};
use crate::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};
use std::sync::atomic::AtomicBool;
use tokio::sync::{Mutex, OwnedMutexGuard};

const STAGE_EVENT_PATH: &str = "ledger/metastore/stage.json";
const LATEST: &str = "ledger/metastore-latest/watermark.json";

struct Stage {
    // The fixture owns all writers and transition operations. Keep its
    // exclusive fence across preparation, the synthetic claim, and recovery.
    fence: OwnedMutexGuard<Fixture>,
    plan: ValidatedPlan,
    id: String,
    activation: LedgerProtocolActivationV1,
    event: MetastoreEvent,
    json: String,
}

impl Stage {
    async fn new() -> Self {
        let mut fence = Arc::new(Mutex::new(Fixture::default())).lock_owned().await;
        let storage = fence.writer();
        let activation = activate_ledger_protocol(&storage, drain()).await.unwrap();
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "fixture".into(),
                drain_attestation: "fixture owns every writer".into(),
                attested_at_ms: OLD,
            },
        )
        .unwrap();
        publish_format_marker(&storage, &marker).await.unwrap();
        fence.legacy(1, OLD, vec![table(X, "name")], false).await;
        fence.principal("p", PrincipalKind::User, true).await;
        fence
            .grant(
                "admit",
                grant("g", "c.s.name", Type::Table, "SELECT", ADMISSION),
                ADMISSION,
            )
            .await;
        let (reader, readonly) = fence.reader(None);
        let report = serde_json::to_value(plan(reader.clone(), options()).await.unwrap()).unwrap();
        let validated = preflight(reader, options(), &report).await.unwrap();
        readonly.assert_read_only();
        let scope = ControlPlaneScope::new("acme", "ws", "ws").unwrap();
        let event = MetastoreEvent::new_scoped(
            &scope,
            "stage",
            4,
            MetastoreMutation::GrantUpserted(GrantRecord {
                lifecycle_state: LifecycleState::Disabled,
                ..grant("staged-g", X, Type::Table, "SELECT", ADMISSION + 1)
            }),
        );
        let json = serde_json::to_string_pretty(&event).unwrap();
        Self {
            fence,
            plan: validated,
            id: report["plan_id"].as_str().unwrap().into(),
            activation,
            event,
            json,
        }
    }

    fn storage(&self) -> ScopedStorage {
        self.fence.writer()
    }

    fn ledger(&self) -> MetastoreLedger {
        MetastoreLedger::new(self.storage()).unwrap()
    }

    fn path(&self, record: &str) -> String {
        let digest = self.id.strip_prefix("sha256:").unwrap();
        format!("ledger/metastore-migration/{digest}/{record}.json")
    }

    async fn prepare(&self, ledger: &MetastoreLedger) -> Result<()> {
        ledger
            .prepare_migration_stage(&self.plan, &self.activation, self.json.clone())
            .await
    }

    async fn claim(&self, event: &MetastoreEvent, json: String) {
        assert!(
            self.storage()
                .head_raw(&self.path("prepared"))
                .await
                .unwrap()
                .is_some()
        );
        let storage = self.storage();
        let intent = MetastoreSlotIntentV1::new(storage.scope(), event, json).unwrap();
        assert!(matches!(
            storage
                .put_raw(
                    &metastore_slot_intent_path(event.sequence),
                    encode(&intent),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
    }

    async fn assert_incomplete(&self) {
        assert!(
            self.storage()
                .head_raw(&self.path("completed"))
                .await
                .unwrap()
                .is_none()
        );
    }

    async fn assert_published_once(&self) {
        let storage = self.storage();
        assert_eq!(
            storage.get_raw(STAGE_EVENT_PATH).await.unwrap(),
            self.json.as_bytes()
        );
        let head = self.ledger().latest_watermark().await.unwrap().unwrap();
        assert_eq!(head.sequence, self.event.sequence);
        assert_eq!(head.event_id, self.event.event_id);
        assert_eq!(storage.list("ledger/metastore/").await.unwrap().len(), 4);
        assert_eq!(
            storage
                .list("ledger/metastore-intents/")
                .await
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            storage
                .list("ledger/metastore-sequences/")
                .await
                .unwrap()
                .len(),
            4
        );
    }

    fn faulted_ledger(
        &self,
        put_suffix: &str,
        get_suffix: &str,
        lose_ack: bool,
    ) -> MetastoreLedger {
        let backend = Arc::new(InterruptedWrite {
            memory: self.fence.backend.clone(),
            put_suffix: put_suffix.into(),
            get_suffix: get_suffix.into(),
            lose_ack,
            landed: AtomicBool::new(false),
        });
        MetastoreLedger::new(ScopedStorage::new(backend, "acme", "ws").unwrap()).unwrap()
    }
}

fn encode(value: &impl Serialize) -> Bytes {
    serde_json::to_vec(value).unwrap().into()
}

#[tokio::test]
async fn restart_requires_a_claim_and_retries_the_exact_stage() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    assert!(
        ledger
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing prepared")
    );
    stage.prepare(&ledger).await.unwrap();
    drop(ledger);

    let restarted = stage.ledger();
    assert!(
        restarted
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing or mismatched intent")
    );
    stage.assert_incomplete().await;
    assert!(
        stage
            .storage()
            .head_raw(&metastore_slot_intent_path(4))
            .await
            .unwrap()
            .is_none()
    );
    stage.claim(&stage.event, stage.json.clone()).await;
    let first = restarted.recover_migration_stage(&stage.id).await.unwrap();
    stage.assert_published_once().await;
    let storage = stage.storage();
    let path = stage.path("completed");
    let checkpoint = storage.head_raw(&path).await.unwrap().unwrap();
    let receipt: Value = serde_json::from_slice(&storage.get_raw(&path).await.unwrap()).unwrap();
    assert_eq!(receipt["successor"], serde_json::to_value(&first).unwrap());
    stage.prepare(&stage.ledger()).await.unwrap();
    assert_eq!(
        stage
            .ledger()
            .recover_migration_stage(&stage.id)
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        storage.head_raw(&path).await.unwrap().unwrap().version,
        checkpoint.version
    );
    drop(stage);
}

#[tokio::test]
async fn restart_recovers_lost_checkpoint_and_append_acknowledgements() {
    let stage = Stage::new().await;
    let prepared = stage.faulted_ledger("/prepared.json", "/prepared.json", true);
    assert!(stage.prepare(&prepared).await.is_err());
    assert!(
        stage
            .storage()
            .head_raw(&metastore_slot_intent_path(4))
            .await
            .unwrap()
            .is_none()
    );
    stage.prepare(&stage.ledger()).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let append = stage.faulted_ledger(STAGE_EVENT_PATH, STAGE_EVENT_PATH, true);
    assert!(append.recover_migration_stage(&stage.id).await.is_err());
    stage.assert_incomplete().await;
    assert_eq!(
        stage.storage().get_raw(STAGE_EVENT_PATH).await.unwrap(),
        stage.json.as_bytes()
    );
    let completed = stage.faulted_ledger("/completed.json", "/completed.json", true);
    assert!(completed.recover_migration_stage(&stage.id).await.is_err());
    stage
        .ledger()
        .recover_migration_stage(&stage.id)
        .await
        .unwrap();
    stage.assert_published_once().await;
    drop(stage);
}

#[tokio::test]
async fn completion_requires_reading_proof_even_after_watermark_acknowledgement() {
    let stage = Stage::new().await;
    stage.prepare(&stage.ledger()).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let interrupted = stage.faulted_ledger(LATEST, STAGE_EVENT_PATH, false);
    assert!(
        interrupted
            .recover_migration_stage(&stage.id)
            .await
            .is_err()
    );
    stage.assert_published_once().await;
    stage.assert_incomplete().await;
    stage
        .ledger()
        .recover_migration_stage(&stage.id)
        .await
        .unwrap();

    // A surviving receipt and watermark cannot stand in for a missing event.
    stage.storage().delete(STAGE_EVENT_PATH).await.unwrap();
    assert!(
        stage
            .ledger()
            .recover_migration_stage(&stage.id)
            .await
            .is_err()
    );
    assert!(
        stage
            .storage()
            .head_raw(STAGE_EVENT_PATH)
            .await
            .unwrap()
            .is_none()
    );
    drop(stage);
}

#[tokio::test]
async fn changed_payload_foreign_scope_and_competing_slot_are_refused() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    let edited = format!("{}\n", stage.json);
    assert!(
        ledger
            .prepare_migration_stage(&stage.plan, &stage.activation, edited)
            .await
            .is_err()
    );

    let storage = stage.storage();
    let foreign = ScopedStorage::new(stage.fence.backend.clone(), "acme", "other").unwrap();
    let path = stage.path("prepared");
    foreign
        .put_raw(
            &path,
            storage.get_raw(&path).await.unwrap(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(
        MetastoreLedger::new(foreign.clone())
            .unwrap()
            .recover_migration_stage(&stage.id)
            .await
            .is_err()
    );
    assert!(
        foreign
            .head_raw(&stage.path("completed"))
            .await
            .unwrap()
            .is_none()
    );

    let mut competing = stage.event.clone();
    competing.event_id = "competitor".into();
    stage
        .claim(
            &competing,
            serde_json::to_string_pretty(&competing).unwrap(),
        )
        .await;
    assert!(ledger.recover_migration_stage(&stage.id).await.is_err());
    ledger.governance_mutation_view().await.unwrap();
    assert!(ledger.recover_migration_stage(&stage.id).await.is_err());
    assert_eq!(
        ledger.latest_watermark().await.unwrap().unwrap().sequence,
        4
    );
    assert!(
        storage
            .head_raw(&metastore_slot_intent_path(5))
            .await
            .unwrap()
            .is_none()
    );
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn existing_intent_must_match_the_prepared_bytes() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    stage.claim(&stage.event, format!("{}\n", stage.json)).await;
    assert!(ledger.recover_migration_stage(&stage.id).await.is_err());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn recovery_refuses_a_different_activation() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let storage = stage.storage();
    let actual = require_ledger_protocol(&storage).await.unwrap();
    let other = LedgerProtocolActivationV1::first(storage.scope(), drain()).unwrap();
    assert_ne!(actual, other);
    storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            encode(&other),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        ledger
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("activation changed")
    );
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
    stage.assert_incomplete().await;
    drop(stage);
}

#[tokio::test]
async fn recovery_requires_the_expected_predecessor() {
    let stage = Stage::new().await;
    let ledger = stage.ledger();
    stage.prepare(&ledger).await.unwrap();
    stage.claim(&stage.event, stage.json.clone()).await;
    let storage = stage.storage();
    // Inject a different owner at the prepared predecessor's slot.
    storage
        .put_raw(
            "ledger/metastore-sequences/00000000000000000003.event_id",
            Bytes::from_static(b"another-admission"),
            WritePrecondition::None,
        )
        .await
        .unwrap();
    assert!(
        ledger
            .recover_migration_stage(&stage.id)
            .await
            .unwrap_err()
            .to_string()
            .contains("expected predecessor changed")
    );
    assert!(storage.head_raw(STAGE_EVENT_PATH).await.unwrap().is_none());
    stage.assert_incomplete().await;
    drop(stage);
}

struct InterruptedWrite {
    memory: Arc<MemoryBackend>,
    put_suffix: String,
    get_suffix: String,
    lose_ack: bool,
    landed: AtomicBool,
}

#[async_trait]
impl StorageBackend for InterruptedWrite {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if self.landed.load(Ordering::Relaxed) && path.ends_with(&self.get_suffix) {
            return Err(Error::storage("fixture lost access to the confirming read"));
        }
        self.memory.get(path).await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let result = self.memory.put(path, bytes, condition).await?;
        if path.ends_with(&self.put_suffix) {
            self.landed.store(true, Ordering::Relaxed);
            if self.lose_ack {
                return Err(Error::storage("fixture lost write acknowledgement"));
            }
        }
        Ok(result)
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.memory.head(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.memory.list(prefix).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.memory.delete(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.memory.get_range(path, range).await
    }

    async fn signed_url(&self, path: &str, duration: Duration) -> arco_core::Result<String> {
        self.memory.signed_url(path, duration).await
    }
}
