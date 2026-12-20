//! Synthetic direct-to-attached drill on the production catalog selector.
//!
//! Regular cases use isolated memory and a Tokio-task interruption. The ignored
//! gate uses versioned loopback S3 and a real process exit. Attached reads,
//! slots, route hints and retryable errors are fixture code. The projection
//! notifier is paused, so the audit is checked inside its durable outbox intent.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "fixture contract assertions"
)]

#[path = "support/shared_selector.rs"]
mod shared_selector;

#[path = "support/shared_selector_s3.rs"]
mod s3;

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::{
    ArcoStateAdmin, ArcoStateReader, CATALOG_PARQUET_PROJECTION_CONSUMER_ID, Catalog, CatalogError,
    ControlMvpStateStore, ProjectionIntentV1, ScanRequest, StateToken, WriteOptions,
};
use arco_core::audit::{
    DecisionAuditFields, DecisionAuditKind, DecisionAuditRecord, DecisionAuditScope,
};
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{ControlPlaneScope, ReplayBinding, ScopedStorage};
use bytes::Bytes;
use serde_json::{Value, json};
use shared_selector::{
    ATTACHED_FORMAT, Backend, Fixture, Pause, Pin, STOCK_FORMAT, Selection, digest,
};
use tokio::time::timeout;

const PRINCIPAL: &str = "synthetic-caller";

struct Mutation {
    name: &'static str,
    decision: DecisionAuditRecord,
}

impl Mutation {
    fn new(storage: &ScopedStorage, name: &'static str) -> Self {
        let decision = DecisionAuditRecord::new(
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(storage.scope()),
                request_id: name.into(),
                principal: PRINCIPAL.into(),
                securable: "synthetic-catalog".into(),
                privilege: "CREATE_CATALOG".into(),
                reason: "synthetic-grant".into(),
                allow_via: None,
                watermark: "1".into(),
                identity_cut: None,
                operation: "create_catalog".into(),
            },
        );
        Self { name, decision }
    }

    fn options(&self, storage: &ScopedStorage, principal: &str) -> WriteOptions {
        let caller = CatalogCaller::new(
            principal,
            ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id())
                .unwrap(),
            None,
        );
        WriteOptions::with_idempotency(self.name).with_caller(caller)
    }

    fn audited_options(&self, storage: &ScopedStorage) -> WriteOptions {
        self.options(storage, PRINCIPAL)
            .with_decision_audit(self.decision.clone())
    }

    async fn publish(&self, storage: ScopedStorage) -> arco_catalog::Result<Catalog> {
        let opts = self.audited_options(&storage);
        shared_selector::catalog(storage)
            .enable_class_b_for_release2()
            .create_catalog(self.name, None, opts)
            .await
    }
}

async fn seed(fixture: &Fixture, storage: &ScopedStorage) -> (Mutation, Catalog, StateToken) {
    s3::checkpoint(fixture, "seed-start", &[]);
    let seeded = if s3::active() {
        install_stock_genesis(fixture, storage).await
    } else {
        write_stock_genesis(fixture, storage).await
    };
    s3::checkpoint(fixture, "seeded", &[]);
    seeded
}

async fn write_stock_genesis(
    fixture: &Fixture,
    storage: &ScopedStorage,
) -> (Mutation, Catalog, StateToken) {
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "synthetic-operator".into(),
            drain_attestation: "isolated synthetic fixture".into(),
            attested_at_ms: 1,
        },
    )
    .unwrap();
    let bytes = Bytes::from(serde_json::to_vec(&marker).unwrap());
    assert!(matches!(
        fixture
            .raw
            .put_raw(FORMAT_MARKER_PATH, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap(),
        WriteResult::Success { .. }
    ));
    let seed = Mutation::new(storage, "seed");
    let stock = shared_selector::catalog(storage.clone()).enable_class_b_for_release2();
    let row = stock
        .create_catalog(seed.name, None, seed.audited_options(storage))
        .await
        .unwrap();
    // Reuse the instance that successfully wrote the caller-bound seed.
    fixture.warm_writer.set(stock).ok().unwrap();
    let token = shared_selector::store(storage.clone())
        .current_state_token()
        .await
        .unwrap();
    assert_eq!(token.logical_sequence(), 1);
    (seed, row, token)
}

async fn install_stock_genesis(
    fixture: &Fixture,
    storage: &ScopedStorage,
) -> (Mutation, Catalog, StateToken) {
    let model = fixture.empty_memory();
    let (seed, row, token) = write_stock_genesis(&model, &model.raw).await;
    let expected = current_cut(&shared_selector::store(model.raw.clone())).await;
    fixture.install_genesis(&model).await;
    let before = fixture.trace.puts();
    let stock = shared_selector::catalog(storage.clone()).enable_class_b_for_release2();
    let replayed = stock
        .create_catalog(seed.name, None, seed.audited_options(storage))
        .await
        .unwrap();
    assert_eq!(replayed.id, row.id);
    let observed = current_cut(&shared_selector::store(storage.clone())).await;
    assert_eq!(observed, expected);
    verify_mutation(fixture, storage, &observed, &seed, &row).await;
    assert_eq!(fixture.trace.puts(), before);
    fixture.warm_writer.set(stock).ok().unwrap();
    (seed, row, token)
}

#[tokio::test]
async fn installed_genesis_replays_stock_format_nine_without_writes() {
    let fixture = Fixture::new("genesis-parity");
    let (_, _, token) = install_stock_genesis(&fixture, &fixture.raw).await;
    assert_eq!(token.logical_sequence(), 1);
    assert_eq!(fixture.trace.puts(), 6);
    fixture.assert_cas(&[]);
}

type StockTask = tokio::task::JoinHandle<arco_catalog::Result<Catalog>>;
type ClaimTask = tokio::task::JoinHandle<WriteResult>;

async fn start_race(
    fixture: &Fixture,
    mutation: &Mutation,
    stock_pause: &Pause,
    claim_pause: &Arc<Pause>,
) -> (Pin, Selection, StockTask, ClaimTask) {
    let initial = fixture.pin().await;
    let cut = fixture.inspect(&initial).await;
    let selection = fixture.prepare(&initial, &cut).await.unwrap();
    let stock = fixture.warm_writer.get().unwrap().clone();
    let name = mutation.name;
    let opts = mutation.audited_options(&fixture.raw);
    let direct = tokio::spawn(async move { stock.create_catalog(name, None, opts).await });
    let attach = tokio::spawn({
        let storage = fixture.storage(Backend::direct(fixture, Some(claim_pause.clone())));
        let candidate = selection.clone();
        async move { candidate.select(&storage).await }
    });
    let pending_direct = stock_pause.prepared().await;
    let pending_attach = claim_pause.prepared().await;
    assert_eq!(pending_direct.key, fixture.key);
    assert_eq!(pending_attach.key, fixture.key);
    assert_eq!(pending_direct.version, initial.version);
    assert_eq!(pending_attach.version, initial.version);
    assert_eq!(pending_direct.format, STOCK_FORMAT);
    assert_eq!(pending_attach.format, ATTACHED_FORMAT);
    assert_eq!(stock_pause.initial_read.get().unwrap(), &initial.bytes);
    assert_eq!(fixture.pin().await, initial);
    s3::checkpoint(fixture, "prepared", &[pending_direct, pending_attach]);
    (initial, selection, direct, attach)
}

#[derive(Debug, PartialEq, Eq)]
struct Cut {
    token: StateToken,
    catalogs: Vec<Bytes>,
    receipts: Vec<Bytes>,
    intents: Vec<(String, Bytes)>,
}

async fn read_cut(store: &ControlMvpStateStore, token: StateToken) -> Cut {
    let exact = store.read_at(token.clone()).await.unwrap();
    // The persisted tags identify catalog object rows and idempotency receipts.
    let catalogs = scan_bytes(exact.as_ref(), b"\x01\x01").await;
    let receipts = scan_bytes(exact.as_ref(), b"\x03").await;
    let intents = store
        .projection_outbox_at(token.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|record| (record.record_id().to_owned(), record.payload().clone()))
        .collect();
    Cut {
        token,
        catalogs,
        receipts,
        intents,
    }
}

async fn scan_bytes(reader: &dyn ArcoStateReader, prefix: &[u8]) -> Vec<Bytes> {
    let page = reader.scan(ScanRequest::new(prefix)).await.unwrap();
    assert!(page.continuation().is_none());
    page.entries()
        .iter()
        .map(|entry| entry.value().bytes().clone())
        .collect()
}

async fn verify_mutation(
    fixture: &Fixture,
    storage: &ScopedStorage,
    cut: &Cut,
    mutation: &Mutation,
    original: &Catalog,
) -> Value {
    let reader = shared_selector::catalog(storage.clone());
    let row = reader.get_catalog(mutation.name).await.unwrap().unwrap();
    assert_eq!(row.id, original.id);
    assert_eq!(row.owner_principal_id.as_deref(), Some(PRINCIPAL));
    assert!(cut.catalogs.iter().any(|bytes| {
        let record: Value = serde_json::from_slice(bytes).unwrap();
        record["id"] == original.id && record["name"] == mutation.name
    }));

    let (receipt_bytes, receipt) = cut
        .receipts
        .iter()
        .map(|bytes| (bytes, serde_json::from_slice::<Value>(bytes).unwrap()))
        .find(|(_, receipt)| receipt["response"]["value"]["id"] == original.id)
        .unwrap();
    assert_eq!(receipt["version"], 3);
    assert_eq!(
        receipt["authorityManifestId"],
        cut.token.authority_manifest_id()
    );
    assert_eq!(receipt["logicalSequence"], cut.token.logical_sequence());
    let binding: ReplayBinding = serde_json::from_value(receipt["binding"].clone()).unwrap();
    assert!(binding.scope.is(storage.scope()));
    assert_eq!(binding.principal_id, PRINCIPAL);
    assert_eq!(binding.operation_family, "create_catalog");
    assert_eq!(binding.request_digest, receipt["requestDigest"]);
    let (intent_id, intent) = cut
        .intents
        .iter()
        .map(|(id, bytes)| {
            (
                id,
                serde_json::from_slice::<ProjectionIntentV1>(bytes).unwrap(),
            )
        })
        .find(|(_, intent)| {
            intent.source_authority_manifest_id() == cut.token.authority_manifest_id()
                && intent.source_logical_sequence() == cut.token.logical_sequence()
        })
        .unwrap();
    assert_eq!(intent.intent_id(), intent_id);
    assert_eq!(intent.source_scope(), cut.token.scope());
    assert_eq!(
        intent.projection_kind(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID
    );
    assert_eq!(receipt["logicalSequence"], intent.source_logical_sequence());
    let audit: Value = serde_json::from_slice(intent.payload()).unwrap();
    assert_eq!(audit["requestDigest"], receipt["requestDigest"]);
    assert_eq!(
        audit["authorityManifestId"],
        cut.token.authority_manifest_id()
    );
    assert_eq!(audit["logicalSequence"], cut.token.logical_sequence());
    assert_eq!(audit["actor"], PRINCIPAL);
    assert_eq!(
        audit["decisionAudit"],
        serde_json::to_value(&mutation.decision).unwrap()
    );
    let before_replay = fixture.trace.puts();
    let replay = reader
        .create_catalog(mutation.name, None, mutation.options(storage, PRINCIPAL))
        .await
        .unwrap();
    assert_eq!(replay.id, original.id);
    let matching_replay_puts = fixture.trace.puts() - before_replay;
    assert_eq!(matching_replay_puts, 0, "matching replay PUTs");
    let before_foreign = fixture.trace.puts();
    let foreign = reader
        .create_catalog(
            mutation.name,
            None,
            mutation.options(storage, "other-caller"),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        foreign,
        CatalogError::PreconditionFailed { message }
            if message == "idempotency key was already used for a different catalog request"
    ));
    let different_caller_puts = fixture.trace.puts() - before_foreign;
    assert_eq!(different_caller_puts, 0, "different caller PUTs");
    json!({
        "catalog_id": row.id,
        "receipt_sequence": cut.token.logical_sequence(),
        "matching_replay_puts": matching_replay_puts,
        "different_caller_puts": different_caller_puts,
        "receipt_sha256": digest(receipt_bytes),
        "receipt_manifest": receipt["authorityManifestId"],
        "intent_id": intent_id,
        "audit_id": mutation.decision.id(),
    })
}

fn evidence(
    fixture: &Fixture,
    order: &str,
    initial: &Pin,
    selected: &Pin,
    cut: &Cut,
    mutations: &[Value],
) {
    s3::checkpoint(fixture, "finished", &[]);
    // Write to the runner log even with libtest capture enabled.
    writeln!(
        std::io::stdout().lock(),
        "catalog-shared-selector {}",
        json!({
            "order": order,
            "entry_point": "arco_catalog::ControlCatalogAuthority::create_catalog",
            "selector_key": fixture.key,
            "initial_version": initial.version,
            "initial_sha256": digest(&initial.bytes),
            "selector_attempts": fixture.trace.cas.lock().unwrap().as_slice(),
            "selected_version": selected.version,
            "selected_sha256": digest(&selected.bytes),
            "observed_manifest": cut.token.authority_manifest_id(),
            "observed_sequence": cut.token.logical_sequence(),
            "receipts": cut.receipts.len(),
            "intents": cut.intents.len(),
            "mutations": mutations,
        })
    )
    .unwrap();
}

async fn current_cut(storage: &ScopedStorage) -> Cut {
    let store = shared_selector::store(storage.clone());
    read_cut(&store, store.current_state_token().await.unwrap()).await
}

#[tokio::test]
async fn direct_wins_then_attachment_revalidates_and_preserves_records() {
    direct_wins(Fixture::new("direct-wins")).await;
}

async fn direct_wins(fixture: Fixture) {
    timeout(Duration::from_mins(1), async {
        let stock_pause = Arc::new(Pause::default());
        let claim_pause = Arc::new(Pause::default());
        let stock_storage = fixture.storage(Backend::direct(&fixture, Some(stock_pause.clone())));
        seed(&fixture, &stock_storage).await;
        stock_pause.arm();
        claim_pause.arm();
        let mutation = Mutation::new(&stock_storage, "direct-winner");
        let (initial, stale, direct, attach) = start_race(&fixture, &mutation, &stock_pause, &claim_pause).await;
        stock_pause.resume();
        let original = direct.await.unwrap().unwrap();
        let winning = fixture.pin().await;
        s3::checkpoint(&fixture, "winner-complete", &[]);
        claim_pause.resume();
        assert!(matches!(attach.await.unwrap(), WriteResult::PreconditionFailed { current_version } if current_version == winning.version));
        s3::checkpoint(&fixture, "stale-complete", &[]);
        assert!(fixture.confirm(&stale).await.is_none());
        assert_eq!(fixture.pin().await, winning);
        let winning_token = fixture.inspect(&winning).await;
        let before = read_cut(&shared_selector::store(fixture.raw.clone()), winning_token).await;
        let before_mutation = verify_mutation(&fixture, &fixture.raw, &before, &mutation, &original).await;

        assert!(fixture.prepare(&initial, &before.token).await.is_none());
        let approved = fixture.prepare(&winning, &before.token).await.unwrap();
        assert_ne!(stale.head.nonce, approved.head.nonce);
        s3::checkpoint(&fixture, "revalidated", &[]);
        assert!(matches!(approved.select(&fixture.raw).await, WriteResult::Success { .. }));
        s3::checkpoint(&fixture, "reselected", &[]);
        let selected = fixture.confirm(&approved).await.unwrap();
        let fresh = fixture.selected_reader().await;
        let after = current_cut(&fresh).await;
        assert_eq!(after, before);
        assert_eq!((after.receipts.len(), after.intents.len()), (2, 2));
        let recovered = verify_mutation(&fixture, &fresh, &after, &mutation, &original).await;
        assert_eq!(recovered, before_mutation);
        assert_eq!(fixture.pin().await, selected);
        fixture.assert_cas(&[(STOCK_FORMAT, true), (ATTACHED_FORMAT, false), (ATTACHED_FORMAT, true)]);
        evidence(&fixture, "direct-first", &initial, &selected, &after, &[recovered]);
    }).await.unwrap();
}

fn assert_attached_refusal<T>(result: arco_catalog::Result<T>) {
    assert!(
        matches!(result, Err(CatalogError::UnsupportedAuthorityFormat { message })
        if message.contains("control MVP HEAD: unsupported format Some(10), expected 9"))
    );
}

async fn stale_completion_puts(fixture: &Fixture, direct: StockTask, parked_puts: usize) -> usize {
    assert_attached_refusal(direct.await.unwrap());
    fixture.trace.puts() - parked_puts
}

#[tokio::test]
async fn stale_resume_measurement_detects_an_extra_put() {
    timeout(Duration::from_secs(30), async {
        let fixture = Fixture::new("stale-resume-sensitivity");
        let stock_pause = Arc::new(Pause::default());
        let claim_pause = Arc::new(Pause::default());
        let stock_storage = fixture.storage(Backend::direct(&fixture, Some(stock_pause.clone())));
        seed(&fixture, &stock_storage).await;
        stock_pause.arm();
        claim_pause.arm();
        let mutation = Mutation::new(&stock_storage, "stale-direct");
        let (_, claim, direct, attach) =
            start_race(&fixture, &mutation, &stock_pause, &claim_pause).await;
        claim_pause.resume();
        assert!(matches!(attach.await.unwrap(), WriteResult::Success { .. }));
        let selected = fixture.confirm(&claim).await.unwrap();

        let parked_puts = fixture.trace.puts();
        stock_pause.resume();
        // Inject one fixture PUT inside the measured window without editing the stock writer.
        assert!(matches!(
            fixture
                .raw
                .put_raw(
                    "synthetic-sensitivity/extra-put",
                    Bytes::from_static(b"extra"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
        let additional_puts = stale_completion_puts(&fixture, direct, parked_puts).await;
        assert_eq!(additional_puts, 1);
        fixture.assert_cas(&[(ATTACHED_FORMAT, true), (STOCK_FORMAT, false)]);
        assert_eq!(fixture.pin().await, selected);
        writeln!(
            std::io::stdout().lock(),
            "catalog-shared-selector stale-resume-sensitivity additional_puts={additional_puts}"
        )
        .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn attachment_wins_then_stock_refuses_and_exact_claim_appends() {
    attachment_wins(Fixture::new("attachment-wins")).await;
}

async fn probe_stock_after_loss(fixture: &Fixture, mutation: &Mutation, stale_task_puts: usize) {
    let before = fixture.trace.puts();
    let warm = fixture.warm_writer.get().unwrap();
    assert_attached_refusal(
        warm.create_catalog(mutation.name, None, mutation.audited_options(&fixture.raw))
            .await,
    );
    s3::checkpoint(fixture, "warm-refused", &[]);
    assert_attached_refusal(mutation.publish(fixture.raw.clone()).await);
    s3::checkpoint(fixture, "cold-refused", &[]);
    let next_request_puts = fixture.trace.puts() - before;
    assert_eq!(next_request_puts, 0);
    writeln!(
        std::io::stdout().lock(),
        "catalog-shared-selector-stock-refusals {}",
        json!({
            "stale_resume_additional_puts": stale_task_puts,
            "next_requests": 2,
            "next_request_puts": next_request_puts,
        })
    )
    .unwrap();
    assert_attached_refusal(
        shared_selector::store(fixture.raw.clone())
            .at_current_writer_epoch()
            .await,
    );
    s3::checkpoint(fixture, "epoch-refused", &[]);
    assert_attached_refusal(
        shared_selector::store(fixture.raw.clone())
            .claim_writer_authority()
            .await,
    );
    s3::checkpoint(fixture, "claim-refused", &[]);
    assert_eq!(fixture.trace.puts(), before);
}

async fn attachment_wins(fixture: Fixture) {
    timeout(Duration::from_mins(1), async {
        let stock_pause = Arc::new(Pause::default());
        let claim_pause = Arc::new(Pause::default());
        let stock_storage = fixture.storage(Backend::direct(&fixture, Some(stock_pause.clone())));
        let (seed_mutation, seed_row, seed_token) = seed(&fixture, &stock_storage).await;
        stock_pause.arm();
        claim_pause.arm();
        let mutation = Mutation::new(&stock_storage, "stale-direct");
        let (initial, claim, direct, attach) =
            start_race(&fixture, &mutation, &stock_pause, &claim_pause).await;
        assert!(fixture.confirm(&claim).await.is_none());
        claim_pause.resume();
        assert!(matches!(attach.await.unwrap(), WriteResult::Success { .. }));
        let selected = fixture.confirm(&claim).await.unwrap();
        // The paused CAS has already entered the traced PUT boundary.
        let before_resume = fixture.trace.puts();
        s3::checkpoint(&fixture, "winner-complete", &[]);
        stock_pause.resume();
        let stale_task_puts = stale_completion_puts(&fixture, direct, before_resume).await;
        s3::checkpoint(&fixture, "stale-complete", &[]);
        assert_eq!(stale_task_puts, 0, "PUTs after resuming stale writer");
        fixture.assert_cas(&[(ATTACHED_FORMAT, true), (STOCK_FORMAT, false)]);
        assert_eq!(fixture.pin().await, selected);
        writeln!(std::io::stdout().lock(),
            "catalog-shared-selector stale task puts_at_resume={before_resume} additional_puts={stale_task_puts}"
        ).unwrap();

        probe_stock_after_loss(&fixture, &mutation, stale_task_puts).await;

        let base = fixture.selected_reader().await;
        let base_cut = current_cut(&base).await;
        assert_eq!(base_cut.token, seed_token);
        assert_eq!((base_cut.receipts.len(), base_cut.intents.len()), (1, 1));
        let seed_record = verify_mutation(&fixture, &base, &base_cut, &seed_mutation, &seed_row).await;

        let before = fixture.trace.puts();
        let mut foreign = claim.clone();
        foreign.head.nonce = uuid::Uuid::new_v4();
        assert!(fixture.append_storage(&foreign).await.is_none());
        assert_eq!(fixture.trace.puts(), before);

        let appended = Mutation::new(&stock_storage, "attached-winner");
        let owner = fixture.append_storage(&claim).await.unwrap();
        assert!(fixture.append_storage(&claim).await.is_none());
        s3::checkpoint(&fixture, "owner-start", &[]);
        let row = appended.publish(owner).await.unwrap();
        s3::checkpoint(&fixture, "owner-appended", &[]);
        assert!(fixture.append_storage(&claim).await.is_none());
        let fresh = fixture.selected_reader().await;
        let store = shared_selector::store(fresh.clone());
        let current = current_cut(&fresh).await;
        assert_eq!(current.token.logical_sequence(), 2);
        assert_eq!((current.receipts.len(), current.intents.len()), (2, 2));
        let historical = read_cut(&store, seed_token).await;
        assert_eq!(historical, base_cut);
        assert!(historical.receipts.iter().all(|receipt| current.receipts.contains(receipt)));
        assert!(historical.intents.iter().all(|intent| current.intents.contains(intent)));
        assert!(
            shared_selector::catalog(fresh.clone())
                .get_catalog(mutation.name)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            verify_mutation(&fixture, &fresh, &historical, &seed_mutation, &seed_row).await,
            seed_record
        );
        let appended_record = verify_mutation(&fixture, &fresh, &current, &appended, &row).await;
        assert_eq!(fixture.pin().await, selected);
        fixture.assert_cas(&[(ATTACHED_FORMAT, true), (STOCK_FORMAT, false)]);
        evidence(
            &fixture,
            "attachment-first",
            &initial,
            &selected,
            &current,
            &[seed_record, appended_record],
        );
    })
    .await
    .unwrap();
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct RouteHint {
    claim: Selection,
    version: String,
}

enum RoutedMutation {
    RetryableUnavailable,
    Acknowledged(Catalog),
}

#[derive(Default)]
struct Dispatches {
    attached: usize,
    direct: usize,
}

#[derive(Debug, Default, PartialEq, Eq, serde::Serialize)]
struct Boundary {
    attached_dispatches: usize,
    direct_dispatches: usize,
    puts: usize,
}

impl Boundary {
    fn since(&self, before: &Self) -> Self {
        Self {
            attached_dispatches: self.attached_dispatches - before.attached_dispatches,
            direct_dispatches: self.direct_dispatches - before.direct_dispatches,
            puts: self.puts - before.puts,
        }
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
enum StockPath {
    Cold,
    Warm,
}

impl Dispatches {
    fn observe(&self, fixture: &Fixture) -> Boundary {
        Boundary {
            attached_dispatches: self.attached,
            direct_dispatches: self.direct,
            puts: fixture.trace.puts(),
        }
    }

    async fn send_attached(
        &mut self,
        owner: ScopedStorage,
        mutation: &Mutation,
    ) -> arco_catalog::Result<Catalog> {
        self.attached += 1;
        mutation.publish(owner).await
    }

    async fn send_direct(
        &mut self,
        fixture: &Fixture,
        path: StockPath,
        mutation: &Mutation,
    ) -> arco_catalog::Result<Catalog> {
        self.direct += 1;
        match path {
            StockPath::Cold => mutation.publish(fixture.raw.clone()).await,
            StockPath::Warm => {
                fixture
                    .warm_writer
                    .get()
                    .unwrap()
                    .create_catalog(mutation.name, None, mutation.audited_options(&fixture.raw))
                    .await
            }
        }
    }
}

async fn route_mutation(
    fixture: &Fixture,
    hint: Option<&RouteHint>,
    mutation: &Mutation,
    dispatches: &mut Dispatches,
) -> arco_catalog::Result<RoutedMutation> {
    let Some(hint) = hint else {
        return Ok(RoutedMutation::RetryableUnavailable);
    };
    if fixture
        .confirm(&hint.claim)
        .await
        .is_none_or(|pin| pin.version != hint.version)
    {
        return Ok(RoutedMutation::RetryableUnavailable);
    }
    let Some(owner) = fixture.append_storage(&hint.claim).await else {
        return Ok(RoutedMutation::RetryableUnavailable);
    };
    dispatches
        .send_attached(owner, mutation)
        .await
        .map(RoutedMutation::Acknowledged)
}

async fn cancel_before_hint(
    fixture: &Fixture,
    claim: &Selection,
) -> Arc<std::sync::OnceLock<RouteHint>> {
    let route = Arc::new(std::sync::OnceLock::new());
    let (resume_operator, wait_to_publish) = tokio::sync::oneshot::channel::<()>();
    let (committed, observed_commit) = tokio::sync::oneshot::channel();
    let operator = tokio::spawn({
        let claim = claim.clone();
        let route = route.clone();
        let storage = fixture.raw.clone();
        async move {
            let WriteResult::Success { version } = claim.select(&storage).await else {
                panic!("selection must commit before the simulated interruption");
            };
            committed.send(()).unwrap();
            wait_to_publish.await.unwrap();
            assert!(route.set(RouteHint { claim, version }).is_ok());
        }
    });
    observed_commit.await.unwrap();
    operator.abort();
    assert!(operator.await.unwrap_err().is_cancelled());
    assert!(resume_operator.send(()).is_err());
    assert!(route.get().is_none());
    route
}

async fn probe_stock_paths(
    fixture: &Fixture,
    selected: &Pin,
    cut: &Cut,
    mutation: &Mutation,
    dispatches: &mut Dispatches,
) -> Vec<Value> {
    let mut direct_probes = Vec::new();
    for path in [StockPath::Cold, StockPath::Warm] {
        let before = dispatches.observe(fixture);
        assert_attached_refusal(dispatches.send_direct(fixture, path, mutation).await);
        let counts = dispatches.observe(fixture).since(&before);
        assert_eq!(
            counts,
            Boundary {
                direct_dispatches: 1,
                ..Boundary::default()
            }
        );
        assert_eq!(&fixture.pin().await, selected);
        let probed = current_cut(&fixture.selected_reader().await).await;
        assert_eq!(&probed, cut);
        direct_probes.push(json!({
            "path": path, "boundary": counts,
            "new_receipts": probed.receipts.len() - cut.receipts.len(),
            "new_intents": probed.intents.len() - cut.intents.len(),
        }));
    }
    direct_probes
}

#[tokio::test]
async fn interrupted_operator_leaves_selected_reads_and_retryable_route_gap() {
    timeout(Duration::from_secs(30), async {
        let fixture = Fixture::new("route-gap");
        let (seed_mutation, seed_row, seed_token) = seed(&fixture, &fixture.raw).await;
        let initial = fixture.pin().await;
        let claim = fixture.prepare(&initial, &seed_token).await.unwrap();
        let unselected = fixture.prepare(&initial, &seed_token).await.unwrap();
        let route = cancel_before_hint(&fixture, &claim).await;

        let selected = fixture.confirm(&claim).await.unwrap();
        assert!(fixture.confirm(&unselected).await.is_none());
        let waiting = Mutation::new(&fixture.raw, "route-gap-write");
        let verified = RouteHint {
            claim,
            version: selected.version.clone(),
        };
        let stale = RouteHint {
            version: initial.version.clone(),
            ..verified.clone()
        };
        let wrong_claim = RouteHint {
            claim: unselected,
            version: selected.version.clone(),
        };
        let mut dispatches = Dispatches::default();
        let mut refusals = Vec::new();
        for (case, hint) in [
            ("missing-hint", route.get()),
            ("stale-version", Some(&stale)),
            ("wrong-claim", Some(&wrong_claim)),
        ] {
            let before = dispatches.observe(&fixture);
            let response = route_mutation(&fixture, hint, &waiting, &mut dispatches)
                .await
                .unwrap();
            assert!(
                matches!(response, RoutedMutation::RetryableUnavailable),
                "{case}"
            );
            let counts = dispatches.observe(&fixture).since(&before);
            assert_eq!(counts, Boundary::default(), "{case}");
            assert_eq!(fixture.pin().await, selected);
            refusals.push(json!({"case": case, "boundary": counts}));
        }

        let fresh = fixture.selected_reader().await;
        let cut = current_cut(&fresh).await;
        assert_eq!(cut.token, seed_token);
        assert_eq!((cut.receipts.len(), cut.intents.len()), (1, 1));
        let seed_record = verify_mutation(&fixture, &fresh, &cut, &seed_mutation, &seed_row).await;

        let direct_probes =
            probe_stock_paths(&fixture, &selected, &cut, &waiting, &mut dispatches).await;

        assert!(route.set(verified).is_ok());
        let before = dispatches.observe(&fixture);
        let RoutedMutation::Acknowledged(row) =
            route_mutation(&fixture, route.get(), &waiting, &mut dispatches)
                .await
                .unwrap()
        else {
            panic!("a verified current claim must restore the route");
        };
        let restored_counts = dispatches.observe(&fixture).since(&before);
        assert_eq!(restored_counts.attached_dispatches, 1);
        assert_eq!(restored_counts.direct_dispatches, 0);
        let restored = fixture.selected_reader().await;
        let current = current_cut(&restored).await;
        assert_eq!((current.receipts.len(), current.intents.len()), (2, 2));
        let restored_record = verify_mutation(&fixture, &restored, &current, &waiting, &row).await;
        writeln!(
            std::io::stdout().lock(),
            "catalog-shared-selector route-boundaries {}",
            json!({
                "cancellation": "tokio-task-abort",
                "refusals": refusals,
                "direct_probes": direct_probes,
                "restored": restored_counts,
            })
        )
        .unwrap();
        assert_eq!(fixture.pin().await, selected);
        fixture.assert_cas(&[(ATTACHED_FORMAT, true)]);
        evidence(
            &fixture,
            "route-gap",
            &initial,
            &selected,
            &current,
            &[seed_record, restored_record],
        );
    })
    .await
    .unwrap();
}
