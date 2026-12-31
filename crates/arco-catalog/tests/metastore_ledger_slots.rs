//! ADR-045 P3a: the metastore ledger slot-ownership protocol.
//!
//! Deterministic crash-point and interleaving tests. A writer is paused at a
//! chosen storage step (before that step's effect), then resumed or dropped
//! (a crash); responses are lost by letting a write land and then reporting
//! an error.

#![allow(clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::ops::Range;
#[cfg(feature = "test-utils")]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::metastore::events::{
    LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::protocol::{
    LEDGER_PROTOCOL_ACTIVATION_PATH, LEDGER_PROTOCOL_NOT_ACTIVE, LedgerDrainAttestation,
    LedgerProtocolActivationV1, LedgerProtocolState,
};
use arco_catalog::metastore::ledger::slots::LEDGER_RESERVATION_UNRESOLVED;
use arco_catalog::metastore::ledger::{
    MetastoreLedger, MetastoreLedgerRepairKind, MetastoreLedgerSlotRepairOutcome,
    MetastoreLedgerSlotState, MetastoreLedgerWatermark,
};
use arco_catalog::metastore::replay::MetastoreState;
use arco_catalog::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};
use arco_catalog::{
    CatalogAuthority, CatalogError, CatalogWriter, RegisterTableRequest, Table, Tier1Compactor,
    Tier1Writer, WriteOptions,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, EventId, ScopedStorage};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::oneshot;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";
const SEQUENCES: &str = "ledger/metastore-sequences/";
const PENDING: &str = "ledger/metastore-latest/pending.json";
const LATEST: &str = "ledger/metastore-latest/watermark.json";

// ============================================================================
// Storage harness
// ============================================================================

/// A one-shot fault on the next PUT of a key ending with a suffix.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The PUT fails without writing.
    FailPut,
    /// The PUT writes, then reports an error, as a lost response does.
    LandThenFailPut,
}

struct Pause {
    suffix: String,
    put_contains: Option<String>,
    after: bool,
    arrived: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
}

impl Pause {
    async fn wait(mut self) {
        if let Some(arrived) = self.arrived.take() {
            let _ = arrived.send(());
        }
        if let Some(release) = self.release.take() {
            let _ = release.await;
        }
    }
}

/// Handle on a paused storage operation.
struct Paused {
    arrived: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Paused {
    /// Waits until the selected operation reaches its gate.
    async fn arrived(&mut self) {
        (&mut self.arrived)
            .await
            .expect("the paused operation arrives");
    }

    /// Lets the paused operation proceed.
    fn release(self) {
        let _ = self.release.send(());
    }
}

/// Memory storage with one-shot faults, paused operations, idle-time reporting and
/// a log of every successful create and every delete.
#[derive(Default)]
struct SlotBackend {
    inner: MemoryBackend,
    faults: Mutex<Vec<(Fault, String)>>,
    pauses: Mutex<Vec<Pause>>,
    aged: Mutex<Vec<String>>,
    #[cfg(feature = "format-marker-admin")]
    omitted_listing_fragment: Mutex<Option<String>>,
    creates: Mutex<Vec<String>>,
    deletes: Mutex<Vec<String>>,
    #[cfg(feature = "test-utils")]
    put_attempts: AtomicUsize,
}

impl std::fmt::Debug for SlotBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotBackend").finish_non_exhaustive()
    }
}

impl SlotBackend {
    fn inject(&self, fault: Fault, suffix: &str) {
        self.faults
            .lock()
            .expect("faults")
            .push((fault, suffix.to_string()));
    }

    /// Suffixes of injected faults that no PUT has consumed yet. A fault that
    /// the code under test never reached stays here.
    fn unconsumed_fault_suffixes(&self) -> Vec<String> {
        self.faults
            .lock()
            .expect("faults")
            .iter()
            .map(|(_, suffix)| suffix.clone())
            .collect()
    }

    /// Pauses the next PUT of a key ending with `suffix`, before its effect.
    fn pause_put(&self, suffix: &str) -> Paused {
        self.pause_matching_put(suffix, "", false)
    }

    fn pause_matching_put(&self, suffix: &str, contains: &str, after: bool) -> Paused {
        self.pause_operation(suffix, Some(contains), after)
    }

    #[cfg(all(feature = "test-utils", feature = "format-marker-admin"))]
    fn pause_get(&self, suffix: &str) -> Paused {
        self.pause_operation(suffix, None, false)
    }

    fn pause_operation(&self, suffix: &str, put_contains: Option<&str>, after: bool) -> Paused {
        let (arrived_tx, arrived_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        self.pauses.lock().expect("pauses").push(Pause {
            suffix: suffix.to_string(),
            put_contains: put_contains.map(str::to_string),
            after,
            arrived: Some(arrived_tx),
            release: Some(release_rx),
        });
        Paused {
            arrived: arrived_rx,
            release: release_tx,
        }
    }

    /// Reports every key containing `fragment` as idle for an hour.
    fn age(&self, fragment: &str) {
        self.aged.lock().expect("aged").push(fragment.to_string());
    }

    fn creates_of(&self, suffix: &str) -> usize {
        self.creates
            .lock()
            .expect("creates")
            .iter()
            .filter(|path| path.ends_with(suffix))
            .count()
    }

    /// Scope-relative keys created, in order, under `prefix`.
    fn created_under(&self, prefix: &str) -> Vec<String> {
        self.creates
            .lock()
            .expect("creates")
            .iter()
            .filter_map(|path| {
                path.split_once(prefix)
                    .map(|(_, rest)| format!("{prefix}{rest}"))
            })
            .collect()
    }

    /// Fails the test if any reservation was ever deleted.
    fn assert_no_reservation_deletes(&self) {
        let deleted = self
            .deletes
            .lock()
            .expect("deletes")
            .iter()
            .find(|path| path.contains(SEQUENCES))
            .cloned();
        assert!(deleted.is_none(), "a reservation was deleted: {deleted:?}");
    }

    fn take_fault(&self, path: &str) -> Option<Fault> {
        let mut faults = self.faults.lock().expect("faults");
        let index = faults.iter().position(|(_, suffix)| {
            path.ends_with(suffix.as_str()) || (suffix.ends_with('/') && path.contains(suffix))
        })?;
        Some(faults.remove(index).0)
    }

    fn take_pause(&self, path: &str, data: Option<&Bytes>) -> Option<Pause> {
        let mut pauses = self.pauses.lock().expect("pauses");
        let index = pauses.iter().position(|pause| {
            path.ends_with(pause.suffix.as_str())
                && match (&pause.put_contains, data) {
                    (None, None) => true,
                    (Some(contains), Some(data)) => {
                        contains.is_empty() || String::from_utf8_lossy(data).contains(contains)
                    }
                    _ => false,
                }
        })?;
        Some(pauses.remove(index))
    }

    fn injected(path: &str) -> arco_core::Error {
        arco_core::Error::Storage {
            message: format!("injected storage fault: {path}"),
            source: None,
        }
    }

    fn record_create(&self, path: &str, result: &WriteResult) {
        if matches!(result, WriteResult::Success { .. }) {
            self.creates.lock().expect("creates").push(path.to_string());
        }
    }
}

#[async_trait]
impl StorageBackend for SlotBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if let Some(pause) = self.take_pause(path, None) {
            pause.wait().await;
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
        #[cfg(feature = "test-utils")]
        self.put_attempts.fetch_add(1, Ordering::Relaxed);
        if let Some(pause) = self.take_pause(path, Some(&data)) {
            let result = if pause.after {
                let result = self
                    .inner
                    .put(path, data.clone(), precondition.clone())
                    .await?;
                self.record_create(path, &result);
                Some(result)
            } else {
                None
            };
            pause.wait().await;
            if let Some(result) = result {
                return Ok(result);
            }
        }
        match self.take_fault(path) {
            Some(Fault::FailPut) => Err(Self::injected(path)),
            Some(Fault::LandThenFailPut) => {
                let result = self.inner.put(path, data, precondition).await?;
                self.record_create(path, &result);
                Err(Self::injected(path))
            }
            None => {
                let result = self.inner.put(path, data, precondition).await?;
                self.record_create(path, &result);
                Ok(result)
            }
        }
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.deletes.lock().expect("deletes").push(path.to_string());
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        #[cfg(feature = "format-marker-admin")]
        if self
            .omitted_listing_fragment
            .lock()
            .expect("listing fault")
            .as_ref()
            .is_some_and(|fragment| prefix.contains(fragment))
        {
            return Ok(Vec::new());
        }
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let mut meta = self.inner.head(path).await?;
        let aged = self
            .aged
            .lock()
            .expect("aged")
            .iter()
            .any(|fragment| path.contains(fragment.as_str()));
        if let (true, Some(meta)) = (aged, meta.as_mut()) {
            meta.last_modified = Some(chrono::Utc::now() - chrono::Duration::hours(1));
        }
        Ok(meta)
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

// ============================================================================
// Fixtures
// ============================================================================

struct Fixture {
    backend: Arc<SlotBackend>,
    storage: ScopedStorage,
    ledger: MetastoreLedger,
}

fn fixture() -> Fixture {
    let backend = Arc::new(SlotBackend::default());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).expect("storage");
    let ledger = MetastoreLedger::new(storage.clone()).expect("ledger");
    Fixture {
        backend,
        storage,
        ledger,
    }
}

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).expect("scope")
}

fn principal(event_id: &str, sequence: u64, principal_id: &str) -> MetastoreEvent {
    MetastoreEvent::new_scoped(
        &scope(),
        event_id,
        sequence,
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal_id.into(),
            name: principal_id.into(),
            principal_kind: PrincipalKind::User,
            owner: "admin".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: i64::try_from(sequence).expect("time"),
            properties: BTreeMap::new(),
        }),
    )
}

fn event_bytes(event: &MetastoreEvent) -> Bytes {
    Bytes::from(serde_json::to_vec_pretty(event).expect("event bytes"))
}

fn event_key(event_id: &str) -> String {
    format!("ledger/metastore/{event_id}.json")
}

fn reservation_key(sequence: u64) -> String {
    format!("{SEQUENCES}{sequence:020}.event_id")
}

fn drain(deployment: &str) -> LedgerDrainAttestation {
    LedgerDrainAttestation {
        attested_by: "operator".into(),
        deployment_id: deployment.into(),
        statement: "every pre-release-1 governance writer stopped".into(),
        attested_at_ms: 1,
    }
}

/// Stores an active activation record, as the offline cutover tooling does.
/// The record writer itself is compiled only with `format-marker-admin`.
async fn activate(storage: &ScopedStorage) -> LedgerProtocolActivationV1 {
    let record =
        LedgerProtocolActivationV1::first(storage.scope(), drain("release-1/a")).expect("record");
    storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            serde_json::to_vec_pretty(&record).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("activate");
    record
}

async fn publish_marker(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("publish marker");
}

fn watermark(event_id: &str, sequence: u64) -> MetastoreLedgerWatermark {
    MetastoreLedgerWatermark {
        event_id: event_id.into(),
        sequence,
    }
}

async fn read(storage: &ScopedStorage, key: &str) -> Option<Bytes> {
    match storage.get_raw(key).await {
        Ok(bytes) => Some(bytes),
        Err(arco_core::Error::NotFound(_)) => None,
        Err(error) => panic!("read {key}: {error}"),
    }
}

/// Every slot in `1..=head` holds exactly one event, under the event ID its
/// reservation names, and no event lies above the head.
async fn assert_one_event_per_slot(fixture: &Fixture) -> MetastoreState {
    let events = fixture.ledger.load_events().await.expect("events");
    let head = fixture
        .ledger
        .latest_watermark()
        .await
        .expect("head settles")
        .map_or(0, |head| head.sequence);
    let mut by_slot = BTreeMap::<u64, Vec<&MetastoreEvent>>::new();
    for event in &events {
        by_slot.entry(event.sequence).or_default().push(event);
    }
    for (sequence, slot) in &by_slot {
        assert_eq!(slot.len(), 1, "slot {sequence} holds {slot:?}");
        assert!(*sequence <= head, "event above the head: {slot:?}");
        let owner = read(&fixture.storage, &reservation_key(*sequence))
            .await
            .expect("every event slot is reserved");
        assert_eq!(
            owner.as_ref(),
            slot.first().expect("one event").event_id.as_bytes()
        );
    }
    fixture.backend.assert_no_reservation_deletes();
    fixture.ledger.replay().await.expect("replay")
}

fn assert_message(error: &CatalogError, needle: &str) {
    assert!(error.to_string().contains(needle), "{error:?}");
}

// ============================================================================
// Activation (acceptance 6a, first half)
// ============================================================================

/// Without the activation record, new-protocol reservation and adoption
/// refuse with `ledger_protocol_not_active`, and today's protocol keeps
/// serving existing writers without writing an intent.
#[tokio::test]
async fn without_the_activation_record_the_new_protocol_refuses() {
    let fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("evt-1", 1, "alice"))
        .await
        .expect("today's protocol still appends");

    let refused = fixture
        .ledger
        .append_owned(&principal("evt-2", 2, "bob"))
        .await
        .expect_err("owned append refuses");
    assert_message(&refused, LEDGER_PROTOCOL_NOT_ACTIVE);
    assert!(matches!(
        refused,
        CatalogError::RequestFailed {
            http_status: 409,
            ..
        }
    ));
    assert_message(
        &fixture
            .ledger
            .recover_slots()
            .await
            .expect_err("adoption refuses"),
        LEDGER_PROTOCOL_NOT_ACTIVE,
    );
    assert_message(
        &fixture
            .ledger
            .repair_slots("operator")
            .await
            .expect_err("repair refuses"),
        LEDGER_PROTOCOL_NOT_ACTIVE,
    );
    let outcomes = fixture
        .storage
        .list("decision-audit/v1/outcomes/")
        .await
        .expect("outcomes");
    let [path] = outcomes.as_slice() else {
        panic!("expected one terminal audit outcome")
    };
    let bytes = fixture
        .storage
        .get_raw(path.as_str())
        .await
        .expect("outcome");
    let outcome: serde_json::Value = serde_json::from_slice(&bytes).expect("audit JSON");
    assert_eq!(
        outcome
            .pointer("/kind/outcome/result")
            .and_then(serde_json::Value::as_str),
        Some("failed")
    );
    assert_message(
        &fixture
            .ledger
            .append_owned_plan(vec![principal("evt-2", 2, "bob")], |_, _, _| Ok(vec![]))
            .await
            .expect_err("planned append refuses"),
        LEDGER_PROTOCOL_NOT_ACTIVE,
    );

    // An intent left in an unactivated scope is never adopted.
    let orphan = principal("evt-2", 2, "bob");
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &orphan,
        String::from_utf8(event_bytes(&orphan).to_vec()).expect("utf8"),
    )
    .expect("intent");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(2),
            serde_json::to_vec(&intent).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("intent");
    let (_, next) = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect("view");
    assert_eq!(next, 2);
    assert!(read(&fixture.storage, &event_key("evt-2")).await.is_none());
    assert!(read(&fixture.storage, &reservation_key(2)).await.is_none());
    assert_eq!(
        fixture.backend.created_under("ledger/metastore-intents/"),
        vec![metastore_slot_intent_path(2)]
    );
}

/// A retired record (after a whole-scope rollback) activates nothing.
#[tokio::test]
async fn a_retired_activation_record_activates_nothing() {
    let fixture = fixture();
    let mut record = activate(&fixture.storage).await;
    record.state = LedgerProtocolState::Retired {
        retired_by: "operator".into(),
        reason: "rollback".into(),
        retired_at_ms: 2,
    };
    fixture
        .storage
        .put_raw(
            LEDGER_PROTOCOL_ACTIVATION_PATH,
            serde_json::to_vec_pretty(&record).expect("encode").into(),
            WritePrecondition::None,
        )
        .await
        .expect("retire");

    assert_message(
        &fixture
            .ledger
            .append_owned(&principal("evt-1", 1, "alice"))
            .await
            .expect_err("refused"),
        LEDGER_PROTOCOL_NOT_ACTIVE,
    );
    fixture
        .ledger
        .append_event(&principal("evt-1", 1, "alice"))
        .await
        .expect("today's protocol");
    assert!(
        fixture
            .backend
            .created_under("ledger/metastore-intents/")
            .is_empty()
    );
}

// ============================================================================
// Intent first, then reserve (acceptance 1)
// ============================================================================

/// An activated scope's writers record the intent before the reservation,
/// and the intent holds the event's exact bytes.
#[tokio::test]
async fn an_owned_append_writes_the_intent_before_the_reservation() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let event = principal("evt-1", 1, "alice");
    // Existing writers route through the protocol too.
    let (_, next) = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect("view");
    assert_eq!(next, 1);
    fixture.ledger.append_event(&event).await.expect("append");

    let order = fixture.backend.created_under("ledger/metastore");
    let position = |key: &str| {
        order
            .iter()
            .position(|created| created == key)
            .unwrap_or_else(|| panic!("{key} not created: {order:?}"))
    };
    assert!(position(&metastore_slot_intent_path(1)) < position(&reservation_key(1)));
    assert!(position(&reservation_key(1)) < position(&event_key("evt-1")));
    let intent = MetastoreSlotIntentV1::decode(
        &read(&fixture.storage, &metastore_slot_intent_path(1))
            .await
            .expect("intent"),
        fixture.storage.scope(),
        1,
    )
    .expect("decode");
    assert_eq!(intent.event_json.as_bytes(), event_bytes(&event).as_ref());
    assert_eq!(
        read(&fixture.storage, &event_key("evt-1")).await,
        Some(event_bytes(&event))
    );
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("evt-1", 1))
    );
    assert_one_event_per_slot(&fixture).await;
}

/// Adopting an in-flight intent produces identical bytes: a writer paused
/// before each of its steps resumes after recovery adopted its slot and
/// still succeeds, and the slot holds its exact bytes once.
#[tokio::test]
async fn adopting_an_in_flight_intent_produces_identical_bytes() {
    for step in [reservation_key(2), PENDING.to_string(), event_key("evt-2")] {
        let fixture = fixture();
        activate(&fixture.storage).await;
        fixture
            .ledger
            .append_owned(&principal("evt-1", 1, "alice"))
            .await
            .expect("first");
        let event = principal("evt-2", 2, "bob");
        let mut paused = fixture.backend.pause_put(&step);
        let writer = {
            let ledger = fixture.ledger.clone();
            let event = event.clone();
            tokio::spawn(async move { ledger.append_owned(&event).await })
        };
        paused.arrived().await;

        // Another governance write recovers slot head + 1 first.
        let (state, next) = fixture
            .ledger
            .governance_mutation_view()
            .await
            .expect("recovery adopts the intent");
        assert_eq!(next, 3, "{step}");
        assert!(state.principals.contains_key("bob"), "{step}");
        assert_eq!(
            read(&fixture.storage, &event_key("evt-2")).await,
            Some(event_bytes(&event)),
            "{step}"
        );

        paused.release();
        writer
            .await
            .expect("join")
            .unwrap_or_else(|error| panic!("{step}: the owner proceeds: {error}"));
        assert_eq!(fixture.backend.creates_of(&event_key("evt-2")), 1, "{step}");
        assert_eq!(
            read(&fixture.storage, &event_key("evt-2")).await,
            Some(event_bytes(&event)),
            "{step}"
        );
        assert_eq!(
            fixture.ledger.latest_watermark().await.expect("head"),
            Some(watermark("evt-2", 2)),
            "{step}"
        );
        assert_one_event_per_slot(&fixture).await;
    }
}

#[tokio::test]
async fn table_registration_retries_after_the_slot_intent_lands() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let open = || {
        CatalogAuthority::legacy_existing(
            fixture.storage.clone(),
            Arc::new(Tier1Compactor::new(fixture.storage.clone())),
        )
    };
    let writer = CatalogWriter::new(fixture.storage.clone())
        .with_sync_compactor(Arc::new(Tier1Compactor::new(fixture.storage.clone())));
    writer.initialize().await.expect("catalog bootstrap");
    writer
        .create_namespace("sales", None, WriteOptions::default())
        .await
        .expect("namespace");
    let table = writer
        .register_table(
            RegisterTableRequest {
                namespace: "sales".into(),
                name: "orders".into(),
                format: Some("parquet".into()),
                description: None,
                location: None,
                columns: Vec::new(),
            },
            WriteOptions::default(),
        )
        .await
        .expect("table");
    let event_id = Tier1Writer::new(fixture.storage.clone())
        .read_manifest()
        .await
        .expect("selected manifest")
        .catalog
        .watermark_event_id
        .expect("table event")
        .parse()
        .expect("event ID");
    assert!(matches!(
        open().reconcile_table_securable(event_id).await,
        Err(CatalogError::UnsupportedAuthorityFormat { .. })
    ));
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(1))
            .await
            .is_none()
    );
    publish_marker(&fixture.storage).await;
    let mut paused = fixture.backend.pause_put(&reservation_key(1));
    let authority = open();
    let delivery = tokio::spawn(async move { authority.reconcile_table_securable(event_id).await });
    tokio::time::timeout(Duration::from_secs(10), paused.arrived())
        .await
        .expect("delivery reached reservation after committing its slot intent");
    delivery.abort();
    assert!(
        delivery
            .await
            .expect_err("interrupted writer")
            .is_cancelled()
    );
    assert!(
        fixture
            .ledger
            .replay()
            .await
            .expect("ledger")
            .table_securables
            .is_empty()
    );

    open()
        .reconcile_table_securable(event_id)
        .await
        .expect("retry");
    let state = assert_one_event_per_slot(&fixture).await;
    let registered = state.table_securables.get(&table.id).expect("registration");
    assert_eq!(registered.catalog_event_id, event_id);
    assert!(!registered.retired);
    assert_eq!(fixture.ledger.load_events().await.expect("events").len(), 1);
}

async fn catalog_registration_fixture(
    storage: &ScopedStorage,
) -> arco_catalog::Result<(CatalogWriter, CatalogAuthority, Table, EventId)> {
    let compactor = Arc::new(Tier1Compactor::new(storage.clone()));
    let writer = CatalogWriter::new(storage.clone()).with_sync_compactor(compactor.clone());
    writer.initialize().await?;
    writer
        .create_namespace("sales", None, WriteOptions::default())
        .await?;
    let table = writer
        .register_table(
            RegisterTableRequest {
                namespace: "sales".into(),
                name: "orders".into(),
                format: Some("parquet".into()),
                description: None,
                location: None,
                columns: Vec::new(),
            },
            WriteOptions::default(),
        )
        .await?;
    let registration = Tier1Writer::new(storage.clone())
        .read_manifest()
        .await?
        .catalog
        .watermark_event_id
        .expect("registration witness")
        .parse()?;
    let catalog = CatalogAuthority::legacy_existing(storage.clone(), compactor);
    Ok((writer, catalog, table, registration))
}

#[tokio::test]
async fn selected_drop_recovers_publication_after_tombstone_commit() -> arco_catalog::Result<()> {
    use arco_catalog::catalog_authority::CatalogAuthorityBindings;
    use arco_catalog::metastore::projections::ProjectionRegistry;
    use arco_catalog::metastore::publish::{
        load_published_storage_governance, publish_current_metastore_projection,
    };
    use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
    let fixture = fixture();
    let storage = &fixture.storage;
    activate(storage).await;
    publish_marker(storage).await;
    fixture
        .ledger
        .append_owned(&principal("evt-1", 1, "alice"))
        .await?;
    publish_current_metastore_projection(storage, &ProjectionRegistry::default()).await?;

    let (writer, catalog, table, registration) = catalog_registration_fixture(storage).await?;
    catalog.reconcile_table_securable(registration).await?;
    publish_current_metastore_projection(storage, &ProjectionRegistry::default()).await?;
    let bindings = CatalogAuthorityBindings::default();
    let scanned = deliver_selected_table_securables(storage, &bindings, 32).await?;
    assert_eq!(scanned.deferred_registrations, 1);
    writer
        .drop_table("sales", "orders", WriteOptions::default())
        .await?;

    fixture.backend.inject(
        Fault::FailPut,
        "manifests/metastore_projection.pointer.json",
    );
    assert!(
        deliver_selected_table_securables(storage, &bindings, 32)
            .await
            .is_err()
    );
    assert!(fixture.backend.unconsumed_fault_suffixes().is_empty());
    let watermark = fixture.ledger.latest_watermark().await?;
    assert!(
        fixture
            .ledger
            .replay()
            .await?
            .table_securables
            .get(&table.id)
            .is_some_and(|record| record.retired)
    );
    assert!(matches!(
        load_published_storage_governance(storage).await,
        Err(CatalogError::RequestFailed { http_status: 503, message })
            if message == "storage_governance_projection_stale"
    ));

    let resumed = ScopedStorage::new(fixture.backend.clone(), TENANT, WORKSPACE)?;
    fixture.backend.inject(
        Fault::FailPut,
        "admin/table-securable-retirement/v3/cursor.json",
    );
    assert!(
        deliver_selected_table_securables(&resumed, &bindings, 32)
            .await
            .is_err()
    );
    assert!(fixture.backend.unconsumed_fault_suffixes().is_empty());
    assert_eq!(fixture.ledger.latest_watermark().await?, watermark);
    load_published_storage_governance(storage).await?;
    retry_drop_while_catalog_pointer_refreshes(&fixture, resumed).await?;
    assert_eq!(fixture.ledger.latest_watermark().await?, watermark);
    assert_eq!(fixture.ledger.load_events().await?.len(), 3);
    load_published_storage_governance(storage).await?;
    assert_eq!(
        deliver_selected_table_securables(storage, &bindings, 32)
            .await?
            .examined,
        0
    );
    Ok(())
}

async fn retry_drop_while_catalog_pointer_refreshes(
    fixture: &Fixture,
    resumed: ScopedStorage,
) -> arco_catalog::Result<()> {
    use arco_catalog::catalog_authority::CatalogAuthorityBindings;
    use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
    let bindings = CatalogAuthorityBindings::default();
    let mut paused = fixture
        .backend
        .pause_put("admin/table-securable-retirement/v3/cursor.json");
    let delivery =
        tokio::spawn(
            async move { deliver_selected_table_securables(&resumed, &bindings, 32).await },
        );
    tokio::time::timeout(Duration::from_secs(10), paused.arrived())
        .await
        .expect("publication completed before checkpoint");
    let tier1 = Tier1Writer::new(fixture.storage.clone());
    let guard = tier1.acquire_lock(Duration::from_secs(30), 1).await?;
    tier1.update_locked(&guard, |_| Ok(())).await?;
    guard.release().await?;
    paused.release();
    let report = delivery.await.expect("maintenance joins")?;
    assert!(
        !report.more,
        "pointer-only publication leaves the selected snapshot unchanged"
    );
    assert_eq!(report.retired, 1);
    Ok(())
}

#[tokio::test]
async fn create_and_retirement_recover_in_either_owned_slot_order() -> arco_catalog::Result<()> {
    use arco_catalog::catalog_authority::CatalogAuthorityBindings;
    use arco_catalog::metastore::publish::load_published_storage_governance;
    use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
    for drop_first in [false, true] {
        let fixture = fixture();
        let storage = &fixture.storage;
        activate(storage).await;
        publish_marker(storage).await;
        let (writer, catalog, table, create) = catalog_registration_fixture(storage).await?;
        let bindings = CatalogAuthorityBindings::default();
        deliver_selected_table_securables(storage, &bindings, 32).await?;
        assert!(fixture.ledger.load_events().await?.is_empty());
        writer
            .drop_table("sales", "orders", WriteOptions::default())
            .await?;
        let cursor = "admin/table-securable-retirement/v3/cursor.json";
        let before_drop = storage.get_raw(cursor).await?;
        let mut paused = fixture.backend.pause_put(&reservation_key(1));
        let first = {
            let storage = storage.clone();
            let bindings = bindings.clone();
            let catalog = catalog.clone();
            tokio::spawn(async move {
                if drop_first {
                    deliver_selected_table_securables(&storage, &bindings, 32)
                        .await
                        .map(|_| ())
                } else {
                    catalog.reconcile_table_securable(create).await
                }
            })
        };
        tokio::time::timeout(Duration::from_secs(10), paused.arrived())
            .await
            .expect("first writer's slot intent landed");
        assert!(
            storage
                .head_raw(&metastore_slot_intent_path(1))
                .await?
                .is_some()
        );

        if drop_first {
            // The create arrives while the drop writer is paused. Recovery
            // adopts the drop intent before checking the UUID's state.
            catalog.reconcile_table_securable(create).await?;
            assert_eq!(storage.get_raw(cursor).await?, before_drop);
        } else {
            // The retirement arrives while the create writer is paused and
            // adopts its intent before committing the next slot.
            assert_eq!(
                deliver_selected_table_securables(storage, &bindings, 32)
                    .await?
                    .retired,
                1
            );
        }
        first.abort();
        assert!(
            first
                .await
                .expect_err("first caller missed the response")
                .is_cancelled()
        );
        drop(paused);

        let resumed = ScopedStorage::new(fixture.backend.clone(), TENANT, WORKSPACE)?;
        assert_eq!(
            deliver_selected_table_securables(&resumed, &bindings, 32)
                .await?
                .retired,
            usize::from(drop_first),
        );
        load_published_storage_governance(storage).await?;
        let settled = fixture.ledger.latest_watermark().await?;
        catalog.reconcile_table_securable(create).await?;
        assert_eq!(fixture.ledger.latest_watermark().await?, settled);
        let state = assert_one_event_per_slot(&fixture).await;
        assert!(
            state
                .table_securables
                .get(&table.id)
                .is_some_and(|record| record.retired)
        );
        assert_eq!(
            fixture.ledger.load_events().await?.len(),
            if drop_first { 1 } else { 2 }
        );
        assert_eq!(
            deliver_selected_table_securables(&resumed, &bindings, 32)
                .await?
                .examined,
            0
        );
    }
    Ok(())
}

/// A writer that crashes at any step after its intent landed, including
/// before the pending watermark, is recovered by the next governance write:
/// its exact event publishes at its slot and the next writer plans above it.
#[tokio::test]
async fn a_crash_at_each_step_is_recovered_by_the_next_governance_write() {
    for step in [
        reservation_key(2),
        PENDING.to_string(),
        event_key("evt-2"),
        LATEST.to_string(),
    ] {
        let fixture = fixture();
        activate(&fixture.storage).await;
        fixture
            .ledger
            .append_owned(&principal("evt-1", 1, "alice"))
            .await
            .expect("first");
        let event = principal("evt-2", 2, "bob");
        let mut paused = fixture.backend.pause_put(&step);
        let writer = {
            let ledger = fixture.ledger.clone();
            let event = event.clone();
            tokio::spawn(async move { ledger.append_owned(&event).await })
        };
        paused.arrived().await;
        // The writer crashes before this step's effect.
        writer.abort();
        assert!(writer.await.expect_err("aborted").is_cancelled());
        drop(paused);

        let (state, next) = fixture
            .ledger
            .governance_mutation_view()
            .await
            .unwrap_or_else(|error| panic!("{step}: recovery: {error}"));
        assert_eq!(next, 3, "{step}");
        assert!(state.principals.contains_key("bob"), "{step}");
        assert_eq!(
            read(&fixture.storage, &event_key("evt-2")).await,
            Some(event_bytes(&event)),
            "{step}"
        );
        fixture
            .ledger
            .append_event(&principal("evt-3", 3, "carol"))
            .await
            .unwrap_or_else(|error| panic!("{step}: next writer: {error}"));
        assert_eq!(
            fixture.ledger.latest_watermark().await.expect("head"),
            Some(watermark("evt-3", 3)),
            "{step}"
        );
        assert_one_event_per_slot(&fixture).await;
    }
}

/// A lost or ambiguous response at any step is resolved by retrying the
/// exact bytes: the append succeeds and each object is created once.
#[tokio::test]
async fn a_lost_or_ambiguous_append_is_resolved_with_exact_bytes() {
    for (fault, step) in [
        (Fault::LandThenFailPut, metastore_slot_intent_path(1)),
        (Fault::LandThenFailPut, reservation_key(1)),
        (Fault::LandThenFailPut, event_key("evt-1")),
        (Fault::LandThenFailPut, PENDING.to_string()),
        (Fault::LandThenFailPut, LATEST.to_string()),
        (Fault::FailPut, PENDING.to_string()),
        (Fault::FailPut, LATEST.to_string()),
        (Fault::FailPut, metastore_slot_intent_path(1)),
        (Fault::FailPut, reservation_key(1)),
        (Fault::FailPut, event_key("evt-1")),
    ] {
        let fixture = fixture();
        activate(&fixture.storage).await;
        let event = principal("evt-1", 1, "alice");
        fixture.backend.inject(fault, &step);
        fixture
            .ledger
            .append_owned(&event)
            .await
            .unwrap_or_else(|error| panic!("{fault:?} {step}: {error}"));
        assert_eq!(fixture.backend.creates_of(&step), 1, "{fault:?} {step}");
        assert_eq!(
            read(&fixture.storage, &event_key("evt-1")).await,
            Some(event_bytes(&event)),
            "{fault:?} {step}"
        );
        assert_eq!(
            fixture.ledger.latest_watermark().await.expect("head"),
            Some(watermark("evt-1", 1))
        );
        assert_one_event_per_slot(&fixture).await;
    }
}

/// An event write that keeps failing leaves the slot to recovery: the
/// writer never fences it, and the next governance write adopts the exact
/// bytes.
#[tokio::test]
async fn an_unconfirmed_event_is_left_to_recovery_not_fenced() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let event = principal("evt-1", 1, "alice");
    for _ in 0..4 {
        fixture.backend.inject(Fault::FailPut, &event_key("evt-1"));
    }
    let error = fixture
        .ledger
        .append_owned(&event)
        .await
        .expect_err("the event write keeps failing");
    assert!(matches!(error, CatalogError::Storage { .. }), "{error:?}");
    assert!(read(&fixture.storage, &event_key("evt-1")).await.is_none());

    let (state, next) = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect("recovery adopts");
    assert_eq!(next, 2);
    assert!(state.principals.contains_key("alice"));
    assert_eq!(
        read(&fixture.storage, &event_key("evt-1")).await,
        Some(event_bytes(&event))
    );
    assert_one_event_per_slot(&fixture).await;
}

// ============================================================================
// Readers and unresolved slots
// ============================================================================

/// Readers of an activated scope never fence. They adopt a matching intent
/// once the slot is idle past its bound, and fail closed on a reservation
/// with neither an intent nor an event, which governance writes refuse with
/// `ledger_reservation_unresolved`.
#[tokio::test]
async fn readers_adopt_intents_and_never_fence_in_an_activated_scope() {
    // A writer paused before its event, past the bound.
    let fixture = fixture();
    activate(&fixture.storage).await;
    let event = principal("evt-1", 1, "alice");
    let mut paused = fixture.backend.pause_put(&event_key("evt-1"));
    let writer = {
        let ledger = fixture.ledger.clone();
        let event = event.clone();
        tokio::spawn(async move { ledger.append_owned(&event).await })
    };
    paused.arrived().await;
    let reader = fixture.ledger.clone().with_abandon_after(Duration::ZERO);
    assert_eq!(
        reader.latest_watermark().await.expect("the reader adopts"),
        Some(watermark("evt-1", 1))
    );
    paused.release();
    writer.await.expect("join").expect("the owner proceeds");
    assert_eq!(
        read(&fixture.storage, &event_key("evt-1")).await,
        Some(event_bytes(&event))
    );

    // A reservation with neither an intent nor an event, under a pending
    // watermark and past every bound.
    let fixture = fixture_with_unresolved_slot().await;
    fixture.backend.age(PENDING);
    fixture.backend.age(SEQUENCES);
    let reader = fixture.ledger.clone().with_abandon_after(Duration::ZERO);
    reader
        .latest_watermark()
        .await
        .expect_err("readers fail closed");
    assert!(
        read(&fixture.storage, &event_key("evt-legacy"))
            .await
            .is_none(),
        "no reader fences an activated scope"
    );
    let head = fixture.ledger.inspect_head().await.expect("inspect");
    assert_eq!(head.slots.len(), 1);
    assert_eq!(
        head.slots.first().expect("slot").state,
        MetastoreLedgerSlotState::Unresolved
    );
    let refused = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect_err("in-band writers stop");
    assert_message(&refused, LEDGER_RESERVATION_UNRESOLVED);
    assert!(matches!(
        refused,
        CatalogError::RequestFailed {
            http_status: 503,
            ..
        }
    ));
    let legacy_repair = reader.repair_head().await.expect("operator settlement");
    assert!(legacy_repair.actions.is_empty(), "{legacy_repair:?}");
    assert!(
        read(&fixture.storage, &event_key("evt-legacy"))
            .await
            .is_none()
    );
}

/// A ledger with alice at slot 1, then a writer of today's protocol that
/// reserved slot 2 for `evt-legacy` and raised the pending watermark, but
/// whose event never landed; then the protocol was activated.
async fn fixture_with_unresolved_slot() -> Fixture {
    let fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("evt-1", 1, "alice"))
        .await
        .expect("first");
    fixture
        .storage
        .put_raw(
            &reservation_key(2),
            Bytes::from_static(b"evt-legacy"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("reserve");
    fixture
        .storage
        .put_raw(
            PENDING,
            serde_json::to_vec_pretty(&watermark("evt-legacy", 2))
                .expect("encode")
                .into(),
            WritePrecondition::None,
        )
        .await
        .expect("pending");
    activate(&fixture.storage).await;
    fixture
}

// ============================================================================
// Offline filler repair (acceptance 1)
// ============================================================================

/// A delayed reader can have selected legacy settlement while the scope was inactive.
#[tokio::test]
async fn legacy_reader_rechecks_activation_before_writing_an_abort() {
    let fixture = fixture();
    let event = principal("late", 1, "alice");
    fixture
        .storage
        .put_raw(
            PENDING,
            serde_json::to_vec(&watermark("late", 1))
                .expect("marker")
                .into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("pending");
    let mut paused = fixture.backend.pause_put(&reservation_key(1));
    let ledger = fixture.ledger.clone().with_abandon_after(Duration::ZERO);
    let reader = tokio::spawn(async move { ledger.latest_watermark().await });
    paused.arrived().await;
    activate(&fixture.storage).await;
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &event,
        serde_json::to_string_pretty(&event).expect("event"),
    )
    .expect("intent");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(1),
            serde_json::to_vec(&intent).expect("intent").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("intent");
    paused.release();
    reader
        .await
        .expect("reader")
        .expect_err("legacy fence refuses after activation");
    assert!(read(&fixture.storage, &event_key("late")).await.is_none());
    fixture.ledger.recover_slots().await.expect("adopt");
    assert_eq!(
        read(&fixture.storage, &event_key("late")).await,
        Some(event_bytes(&event))
    );
}

/// Before the marker, filler repair writes a backward-readable filler that
/// re-asserts an existing record verbatim and replays as no change; a paused
/// writer that resumes afterwards cannot publish.
#[tokio::test]
async fn a_paused_writer_cannot_publish_after_pre_marker_filler_repair() {
    let fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("evt-1", 1, "alice"))
        .await
        .expect("first");
    // A writer of today's protocol, paused before its event.
    let late = principal("evt-late", 2, "mallory");
    let mut paused = fixture.backend.pause_put(&event_key("evt-late"));
    let writer = {
        let ledger = fixture.ledger.clone();
        let late = late.clone();
        tokio::spawn(async move { ledger.append_event(&late).await })
    };
    paused.arrived().await;
    activate(&fixture.storage).await;
    let before = fixture.ledger.replay().await.expect("replay");

    let repair = fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("repair");
    assert_eq!(repair.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    assert!(
        repair
            .actions
            .iter()
            .any(|action| action.action == MetastoreLedgerRepairKind::Filled
                && action.sequence == 2
                && action.event_id == "evt-late"),
        "{repair:?}"
    );
    let filler = read(&fixture.storage, &event_key("evt-late"))
        .await
        .expect("filler");
    let mut filler_json: serde_json::Value = serde_json::from_slice(&filler).expect("json");
    let mut source_json: serde_json::Value = serde_json::from_slice(
        &read(&fixture.storage, &event_key("evt-1"))
            .await
            .expect("source"),
    )
    .expect("json");
    // Verbatim apart from the event ID and sequence.
    for value in [&mut filler_json, &mut source_json] {
        let object = value.as_object_mut().expect("object");
        object.remove("event_id");
        object.remove("sequence");
    }
    assert_eq!(filler_json, source_json);
    let after = fixture.ledger.replay().await.expect("replay");
    assert_eq!(after.principals, before.principals);
    assert_eq!(after.principal_names, before.principal_names);
    assert!(!after.principals.contains_key("mallory"));

    paused.release();
    let error = writer
        .await
        .expect("join")
        .expect_err("the paused writer cannot publish");
    assert_message(&error, "already exists with different content");
    assert_eq!(
        read(&fixture.storage, &event_key("evt-late")).await,
        Some(filler)
    );
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("evt-late", 2))
    );
    assert_one_event_per_slot(&fixture).await;
}

/// After the marker, filler repair writes the dedicated no-op.
#[tokio::test]
async fn post_marker_filler_repair_writes_the_dedicated_no_op() {
    let fixture = fixture_with_unresolved_slot().await;
    publish_marker(&fixture.storage).await;
    let repair = fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("repair");
    assert_eq!(repair.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    let filler: MetastoreEvent = serde_json::from_slice(
        &read(&fixture.storage, &event_key("evt-legacy"))
            .await
            .expect("filler"),
    )
    .expect("decode");
    assert_eq!(filler.mutation, MetastoreMutation::AppendAborted);
    assert_eq!(filler.sequence, 2);
    assert_one_event_per_slot(&fixture).await;
}

/// A repair of a ledger without an indexed root still settles the no-op of an
/// earlier run, and reports it. A reader settles it to the same position.
#[tokio::test]
async fn repair_reports_the_no_op_of_an_earlier_run() {
    let fixture = fixture_with_unresolved_slot().await;
    publish_marker(&fixture.storage).await;
    let older = read(&fixture.storage, LATEST).await.expect("watermark");
    fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("first repair");
    let filler = read(&fixture.storage, &event_key("evt-legacy")).await;
    let rewind = || async {
        fixture
            .storage
            .put_raw(LATEST, older.clone(), WritePrecondition::None)
            .await
            .expect("rewind");
    };

    rewind().await;
    let repair = fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("second repair");
    assert_eq!(repair.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    let settled = Some(watermark("evt-legacy", 2));
    assert_eq!(repair.after.watermark, settled);
    let actions: Vec<_> = repair
        .actions
        .iter()
        .map(|action| (action.action, action.sequence, action.event_id.as_str()))
        .collect();
    assert_eq!(
        actions,
        [(MetastoreLedgerRepairKind::RolledForward, 2, "evt-legacy")]
    );

    rewind().await;
    let read_back = fixture.ledger.latest_watermark().await.expect("reader");
    assert_eq!(read_back, settled);
    assert_eq!(
        read(&fixture.storage, &event_key("evt-legacy")).await,
        filler
    );
}

/// Stage a valid owned append that has planned but has not yet claimed its
/// intent. Install the test's stranded legacy reservation at that boundary.
async fn compete_for_stranded_slot(
    fixture: &Fixture,
    event: &MetastoreEvent,
) -> (Paused, tokio::task::JoinHandle<Result<(), CatalogError>>) {
    let mut append_paused = fixture
        .backend
        .pause_put(&metastore_slot_intent_path(event.sequence));
    let ledger = fixture.ledger.clone();
    let candidate = event.clone();
    let append = tokio::spawn(async move { ledger.append_owned(&candidate).await });
    tokio::time::timeout(Duration::from_secs(10), append_paused.arrived())
        .await
        .expect("append reaches the intent key");
    fixture
        .storage
        .put_raw(
            &reservation_key(event.sequence),
            event.event_id.clone().into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("fixture reservation");
    (append_paused, append)
}

#[tokio::test]
async fn owned_append_and_audited_repair_share_the_slot_decision() {
    let fixture = fixture();
    let first = principal("evt-1", 1, "alice");
    fixture.ledger.append_event(&first).await.expect("first");
    activate(&fixture.storage).await;
    let (append_paused, append) =
        compete_for_stranded_slot(&fixture, &principal("evt-late", 2, "bob")).await;
    let intent_path = metastore_slot_intent_path(2);
    let mut repair_paused = fixture.backend.pause_put(&event_key("evt-late"));
    let ledger = fixture.ledger.clone();
    let repair = tokio::spawn(async move { ledger.repair_slots("operator").await });
    tokio::time::timeout(Duration::from_secs(10), repair_paused.arrived())
        .await
        .expect("repair reaches the event key");
    let fence = read(&fixture.storage, &intent_path).await;
    let attempts = fixture
        .storage
        .list("decision-audit/v1/attempts/")
        .await
        .expect("audit attempt");
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        read(&fixture.storage, LATEST)
            .await
            .map(
                |bytes| serde_json::from_slice::<MetastoreLedgerWatermark>(&bytes)
                    .expect("watermark")
            ),
        Some(watermark("evt-1", 1))
    );

    append_paused.release();
    let append_result = append.await.expect("append task");
    assert_eq!(
        fixture
            .ledger
            .recover_slots()
            .await
            .expect("settle the durable choice"),
        Some(watermark("evt-late", 2))
    );
    repair_paused.release();
    let repair = repair.await.expect("repair task").expect("repair");
    assert!(
        append_result.is_err(),
        "append must lose to the acknowledged repair intent"
    );
    assert_eq!(repair.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    let intent = MetastoreSlotIntentV1::decode(
        &fence.expect("durable repair intent"),
        fixture.storage.scope(),
        2,
    )
    .expect("valid intent");
    assert_eq!(intent.event_id, "evt-late");
    let filler = intent.event().expect("filler");
    assert_eq!(filler.mutation, first.mutation);
    assert_eq!(
        read(&fixture.storage, &event_key("evt-late")).await,
        Some(Bytes::from(intent.event_json))
    );
    assert_eq!(fixture.backend.creates_of(&event_key("evt-late")), 1);

    let state = assert_one_event_per_slot(&fixture).await;
    assert!(state.principals.contains_key("alice"));
    assert!(!state.principals.contains_key("bob"));
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("evt-late", 2))
    );
    let next = principal("evt-next", 3, "carol");
    fixture
        .ledger
        .append_owned(&next)
        .await
        .expect("next event");
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("evt-next", 3))
    );

    let [path] = attempts.as_slice() else {
        panic!("expected one attempt")
    };
    assert_committed_repair_audit(&fixture.storage, path.as_str()).await;
}

async fn assert_committed_repair_audit(storage: &ScopedStorage, attempt_path: &str) {
    let bytes = storage.get_raw(attempt_path).await.expect("attempt");
    let attempt: serde_json::Value = serde_json::from_slice(&bytes).expect("attempt JSON");
    let id = attempt
        .pointer("/0/id")
        .and_then(serde_json::Value::as_str)
        .expect("attempt ID");
    let bytes = storage
        .get_raw(&format!("decision-audit/v1/outcomes/{id}.json"))
        .await
        .expect("linked outcome");
    let outcome: serde_json::Value = serde_json::from_slice(&bytes).expect("outcome JSON");
    assert_eq!(
        outcome.pointer("/kind/outcome"),
        Some(&serde_json::json!({"attempt_id": id, "result": "committed"}))
    );
}

#[tokio::test]
async fn repair_rolls_forward_the_winning_owned_intent() {
    let fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("evt-1", 1, "alice"))
        .await
        .expect("first");
    activate(&fixture.storage).await;
    let event = principal("evt-late", 2, "bob");
    let (append_paused, append) = compete_for_stranded_slot(&fixture, &event).await;
    let mut repair_paused = fixture.backend.pause_put(&metastore_slot_intent_path(2));
    let ledger = fixture.ledger.clone();
    let repair = tokio::spawn(async move { ledger.repair_slots("operator").await });
    tokio::time::timeout(Duration::from_secs(10), repair_paused.arrived())
        .await
        .expect("repair claims the shared intent key");
    append_paused.release();
    append.await.expect("append task").expect("writer wins");
    repair_paused.release();
    let repair = repair.await.expect("repair task").expect("repair");
    assert_eq!(repair.outcome, MetastoreLedgerSlotRepairOutcome::Resolved);
    assert!(
        repair
            .actions
            .iter()
            .all(|action| action.action != MetastoreLedgerRepairKind::Filled)
    );
    assert_eq!(
        read(&fixture.storage, &event_key("evt-late")).await,
        Some(event_bytes(&event))
    );
    assert_eq!(fixture.backend.creates_of(&event_key("evt-late")), 1);
    let state = assert_one_event_per_slot(&fixture).await;
    assert!(state.principals.contains_key("bob"));
}

#[tokio::test]
async fn repair_refuses_filler_from_an_inconsistent_prefix() {
    let fixture = fixture_with_unresolved_slot().await;
    // Model historical data whose predecessor is stored under the right key
    // but belongs to a different tenant.
    let mut predecessor = principal("evt-1", 1, "alice");
    predecessor.scope.as_mut().expect("scope").tenant_id = "other".into();
    fixture
        .storage
        .put_raw(
            &event_key("evt-1"),
            event_bytes(&predecessor),
            WritePrecondition::None,
        )
        .await
        .expect("fixture predecessor");
    let before = read(&fixture.storage, LATEST).await;
    fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect_err("foreign predecessor");
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(2))
            .await
            .is_none()
    );
    assert!(
        read(&fixture.storage, &event_key("evt-legacy"))
            .await
            .is_none()
    );
    assert_eq!(read(&fixture.storage, LATEST).await, before);
}

/// The empty-ledger orphan: the first slot is reserved but has no intent
/// and no event. No compatible filler exists, so repair reports it orphaned
/// and writes nothing, and the scope stays fail-closed.
#[tokio::test]
async fn an_orphaned_first_slot_stays_fail_closed() {
    let fixture = fixture();
    fixture
        .storage
        .put_raw(
            &reservation_key(1),
            Bytes::from_static(b"evt-orphan"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("reserve");
    activate(&fixture.storage).await;

    let repair = fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect("repair");
    assert_eq!(
        repair.outcome,
        MetastoreLedgerSlotRepairOutcome::Orphaned {
            sequence: 1,
            event_id: "evt-orphan".into(),
        }
    );
    assert!(
        read(&fixture.storage, &event_key("evt-orphan"))
            .await
            .is_none()
    );
    assert_message(
        &fixture
            .ledger
            .governance_mutation_view()
            .await
            .expect_err("fail closed"),
        LEDGER_RESERVATION_UNRESOLVED,
    );
    assert_eq!(fixture.ledger.load_events().await.expect("events").len(), 0);
    fixture.backend.assert_no_reservation_deletes();
}

// ============================================================================
// Collisions and stale markers
// ============================================================================

/// After a sequence collision only the unpublished suffix is re-planned:
/// published events keep their sequence and bytes.
#[tokio::test]
async fn a_collision_re_plans_only_the_suffix() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let first = principal("plan-1", 1, "alice");
    let second = principal("plan-2", 2, "bob");
    let third = principal("plan-3", 3, "carol");
    // A competitor's intent for slot 2, in flight.
    let competitor = principal("other-2", 2, "dave");
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &competitor,
        String::from_utf8(event_bytes(&competitor).to_vec()).expect("utf8"),
    )
    .expect("intent");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(2),
            serde_json::to_vec_pretty(&intent).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("competitor intent");

    let mut replans = Vec::new();
    let published = fixture
        .ledger
        .append_owned_plan(vec![first.clone(), second, third], |state, next, suffix| {
            replans.push((next, suffix.len()));
            assert!(state.principals.contains_key("dave"));
            Ok(suffix
                .iter()
                .zip(next..)
                .map(|(event, sequence)| {
                    let mut event = event.clone();
                    event.event_id = format!("{}-replanned", event.event_id);
                    event.sequence = sequence;
                    event
                })
                .collect())
        })
        .await
        .expect("plan");
    assert_eq!(replans, vec![(3, 2)]);
    assert_eq!(published.len(), 3);
    assert_eq!(published.first(), Some(&first));
    assert_eq!(
        read(&fixture.storage, &event_key("plan-1")).await,
        Some(event_bytes(&first))
    );
    assert_eq!(
        published
            .iter()
            .map(|event| (event.event_id.as_str(), event.sequence))
            .collect::<Vec<_>>(),
        vec![
            ("plan-1", 1),
            ("plan-2-replanned", 3),
            ("plan-3-replanned", 4)
        ]
    );
    assert!(read(&fixture.storage, &event_key("plan-2")).await.is_none());
    let state = assert_one_event_per_slot(&fixture).await;
    assert!(state.principals.contains_key("dave"));
    assert_eq!(
        fixture.ledger.latest_watermark().await.expect("head"),
        Some(watermark("plan-3-replanned", 4))
    );
}

/// A pending watermark whose slot has no reservation, intent or event is
/// stale: the slot is free and the next append replaces the marker.
#[tokio::test]
async fn a_stale_pending_marker_frees_its_slot() {
    let fixture = fixture();
    fixture
        .ledger
        .append_event(&principal("evt-1", 1, "alice"))
        .await
        .expect("first");
    fixture
        .storage
        .put_raw(
            PENDING,
            serde_json::to_vec_pretty(&watermark("evt-gone", 2))
                .expect("encode")
                .into(),
            WritePrecondition::None,
        )
        .await
        .expect("stale pending");
    activate(&fixture.storage).await;
    assert!(
        fixture
            .ledger
            .inspect_head()
            .await
            .expect("inspect stale pending")
            .slots
            .is_empty()
    );
    assert_eq!(
        fixture
            .ledger
            .latest_watermark()
            .await
            .expect("readers serve"),
        Some(watermark("evt-1", 1))
    );
    let (_, next) = fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect("view");
    assert_eq!(next, 2);
    fixture
        .ledger
        .append_event(&principal("evt-2", 2, "bob"))
        .await
        .expect("append");
    assert_eq!(
        read(&fixture.storage, PENDING)
            .await
            .map(|bytes| serde_json::from_slice::<MetastoreLedgerWatermark>(&bytes).expect("json")),
        Some(watermark("evt-2", 2))
    );
    assert_one_event_per_slot(&fixture).await;
}

// ============================================================================
// No reservation deletes (acceptance 2)
// ============================================================================

/// An event ID reused at a new sequence is rejected before anything is
/// reserved, so today's protocol never needs to release a reservation.
#[tokio::test]
async fn a_reused_event_id_is_rejected_before_it_reserves() {
    for activated in [false, true] {
        let fixture = fixture();
        if activated {
            activate(&fixture.storage).await;
        }
        fixture
            .ledger
            .append_event(&principal("evt-1", 1, "alice"))
            .await
            .expect("first");
        let error = fixture
            .ledger
            .append_event(&principal("evt-1", 2, "bob"))
            .await
            .expect_err("reuse");
        assert_message(&error, "already exists with different content");
        assert!(read(&fixture.storage, &reservation_key(2)).await.is_none());
        assert!(
            read(&fixture.storage, &metastore_slot_intent_path(2))
                .await
                .is_none()
        );
        fixture
            .ledger
            .append_event(&principal("evt-2", 2, "bob"))
            .await
            .expect("the slot stays free");
        assert_one_event_per_slot(&fixture).await;
    }
}

/// Static check: no metastore ledger source deletes anything.
#[test]
fn no_ledger_source_deletes_a_reservation() {
    let sources = [
        ("ledger.rs", include_str!("../src/metastore/ledger.rs")),
        (
            "ledger/head.rs",
            include_str!("../src/metastore/ledger/head.rs"),
        ),
        (
            "ledger/slots.rs",
            include_str!("../src/metastore/ledger/slots.rs"),
        ),
        (
            "ledger/filler.rs",
            include_str!("../src/metastore/ledger/filler.rs"),
        ),
        (
            "ledger/protocol.rs",
            include_str!("../src/metastore/ledger/protocol.rs"),
        ),
    ];
    for (name, source) in sources {
        for (line, text) in source.lines().enumerate() {
            let code = text.split("//").next().unwrap_or_default();
            assert!(
                !code.contains(".delete(") && !code.contains("delete_raw"),
                "{name}:{}: the metastore ledger must never delete: {text}",
                line + 1
            );
        }
    }
}

#[tokio::test]
async fn direct_append_cannot_bypass_an_unresolved_predecessor() {
    let fixture = fixture_with_unresolved_slot().await;
    let error = fixture
        .ledger
        .append_event(&principal("evt-3", 3, "bob"))
        .await
        .expect_err("unresolved head");
    assert_message(&error, LEDGER_RESERVATION_UNRESOLVED);
    assert!(
        read(&fixture.storage, &metastore_slot_intent_path(3))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn recovery_validates_the_embedded_scope_before_adoption() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let mut event = principal("foreign", 1, "bob");
    event.scope.as_mut().expect("scoped event").tenant_id = "other".into();
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &event,
        serde_json::to_string(&event).expect("event"),
    )
    .expect("envelope");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(1),
            serde_json::to_vec(&intent).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed");
    fixture
        .ledger
        .recover_slots()
        .await
        .expect_err("invalid embedded scope");
    assert!(read(&fixture.storage, &reservation_key(1)).await.is_none());
    assert!(
        read(&fixture.storage, &event_key("foreign"))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn recovery_honors_the_write_gate_before_creating_a_reservation() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let event = principal("evt-1", 1, "alice");
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &event,
        serde_json::to_string(&event).expect("event"),
    )
    .expect("intent");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(1),
            serde_json::to_vec(&intent).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed intent");
    let mut marker = FormatCapabilityMarkerV1::new(
        fixture.storage.scope(),
        MarkerAttestation {
            attested_by: "ops".into(),
            drain_attestation: "drained".into(),
            attested_at_ms: 1,
        },
    )
    .expect("marker");
    marker.minimum = arco_catalog::authz::formats::minimums_above_this_writer();
    fixture
        .storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed marker");
    fixture
        .ledger
        .repair_slots("operator")
        .await
        .expect_err("unsupported repair");
    fixture
        .ledger
        .governance_mutation_view()
        .await
        .expect_err("unsupported writer");
    assert!(read(&fixture.storage, &reservation_key(1)).await.is_none());
}

#[tokio::test]
async fn a_landed_event_with_different_bytes_cannot_settle_an_intent() {
    let fixture = fixture();
    activate(&fixture.storage).await;
    let event = principal("evt-1", 1, "alice");
    let intent = MetastoreSlotIntentV1::new(
        fixture.storage.scope(),
        &event,
        serde_json::to_string(&event).expect("event"),
    )
    .expect("intent");
    fixture
        .storage
        .put_raw(
            &metastore_slot_intent_path(1),
            serde_json::to_vec(&intent).expect("encode").into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed intent");
    fixture
        .storage
        .put_raw(
            &reservation_key(1),
            "evt-1".into(),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed reservation");
    fixture
        .storage
        .put_raw(
            &event_key("evt-1"),
            event_bytes(&principal("evt-1", 1, "bob")),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed occupant");
    let inspected = fixture.ledger.inspect_head().await.expect("inspect");
    assert_eq!(
        inspected.slots.first().expect("slot").state,
        MetastoreLedgerSlotState::Mismatch
    );
    fixture
        .ledger
        .recover_slots()
        .await
        .expect_err("different bytes");
    assert!(read(&fixture.storage, LATEST).await.is_none());
}

#[path = "metastore_ledger_slots/bootstrap.rs"]
mod bootstrap;

#[cfg(feature = "format-marker-admin")]
#[path = "metastore_ledger_slots/activation_recovery.rs"]
mod activation_recovery;

#[path = "metastore_ledger_slots/stage_recovery.rs"]
mod stage_recovery;
