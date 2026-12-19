//! Synthetic direct-to-attached drill on the production catalog selector.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "fixture contract assertions"
)]

#[path = "support/shared_selector.rs"]
mod shared_selector;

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
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "synthetic-operator".into(),
            drain_attestation: "isolated memory backend".into(),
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
    // Reuse this instance in the race so the active marker is already cached.
    fixture.warm_writer.set(stock).ok().unwrap();
    let token = shared_selector::store(storage.clone())
        .current_state_token()
        .await
        .unwrap();
    assert_eq!(token.logical_sequence(), 1);
    (seed, row, token)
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
    (initial, selection, direct, attach)
}

#[derive(Debug, PartialEq, Eq)]
struct Cut {
    token: StateToken,
    receipts: Vec<Bytes>,
    intents: Vec<(String, Bytes)>,
}

async fn read_cut(store: &ControlMvpStateStore, token: StateToken) -> Cut {
    let exact = store.read_at(token.clone()).await.unwrap();
    let receipts = exact
        .scan(ScanRequest::new(b"\x03"))
        .await
        .unwrap()
        .entries()
        .iter()
        .map(|entry| entry.value().bytes().clone())
        .collect();
    let intents = store
        .projection_outbox_at(token.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|record| (record.record_id().to_owned(), record.payload().clone()))
        .collect();
    Cut {
        token,
        receipts,
        intents,
    }
}

async fn verify_mutation(
    storage: &ScopedStorage,
    cut: &Cut,
    mutation: &Mutation,
    original: &Catalog,
) -> Value {
    let reader = shared_selector::catalog(storage.clone());
    let row = reader.get_catalog(mutation.name).await.unwrap().unwrap();
    assert_eq!(row.id, original.id);
    assert_eq!(row.owner_principal_id.as_deref(), Some(PRINCIPAL));
    let (receipt_bytes, receipt) = cut
        .receipts
        .iter()
        .map(|bytes| (bytes, serde_json::from_slice::<Value>(bytes).unwrap()))
        .find(|(_, receipt)| receipt["response"]["value"]["id"] == original.id)
        .unwrap();
    assert_eq!(receipt["version"], 3);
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
        .find(|(_, intent)| intent.source_authority_manifest_id() == receipt["authorityManifestId"])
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
    assert_eq!(audit["authorityManifestId"], receipt["authorityManifestId"]);
    assert_eq!(audit["actor"], PRINCIPAL);
    assert_eq!(
        audit["decisionAudit"],
        serde_json::to_value(&mutation.decision).unwrap()
    );
    let replay = reader
        .create_catalog(mutation.name, None, mutation.options(storage, PRINCIPAL))
        .await
        .unwrap();
    assert_eq!(replay.id, original.id);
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
    json!({
        "catalog_id": row.id,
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
    timeout(Duration::from_secs(30), async {
        let fixture = Fixture::new("direct-wins");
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
        claim_pause.resume();
        assert!(matches!(attach.await.unwrap(), WriteResult::PreconditionFailed { current_version } if current_version == winning.version));
        assert!(fixture.confirm(&stale).await.is_none());
        assert_eq!(fixture.pin().await, winning);
        let before = current_cut(&fixture.raw).await;
        let before_mutation = verify_mutation(&fixture.raw, &before, &mutation, &original).await;

        assert!(fixture.prepare(&initial, &before.token).await.is_none());
        let approved = fixture.prepare(&winning, &before.token).await.unwrap();
        assert_ne!(stale.head.nonce, approved.head.nonce);
        assert!(matches!(approved.select(&fixture.raw).await, WriteResult::Success { .. }));
        let selected = fixture.confirm(&approved).await.unwrap();
        let fresh = fixture.selected_reader().await;
        let after = current_cut(&fresh).await;
        assert_eq!(after, before);
        assert_eq!((after.receipts.len(), after.intents.len()), (2, 2));
        let recovered = verify_mutation(&fresh, &after, &mutation, &original).await;
        assert_eq!(recovered, before_mutation);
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

#[tokio::test]
async fn attachment_wins_then_stock_refuses_and_exact_claim_appends() {
    timeout(Duration::from_secs(30), async {
        let fixture = Fixture::new("attachment-wins");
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
        stock_pause.resume();
        assert_attached_refusal(direct.await.unwrap());
        fixture.assert_cas(&[(ATTACHED_FORMAT, true), (STOCK_FORMAT, false)]);
        assert_eq!(fixture.pin().await, selected);

        let before = fixture.trace.puts();
        let warm = fixture.warm_writer.get().unwrap();
        assert_attached_refusal(
            warm.create_catalog(
                mutation.name,
                None,
                mutation.audited_options(&stock_storage),
            )
            .await,
        );
        assert_attached_refusal(mutation.publish(fixture.raw.clone()).await);
        assert_attached_refusal(
            shared_selector::store(fixture.raw.clone())
                .at_current_writer_epoch()
                .await,
        );
        assert_attached_refusal(
            shared_selector::store(fixture.raw.clone())
                .claim_writer_authority()
                .await,
        );
        assert_eq!(fixture.trace.puts(), before);

        let base = fixture.selected_reader().await;
        let base_cut = current_cut(&base).await;
        assert_eq!(base_cut.token, seed_token);
        assert_eq!((base_cut.receipts.len(), base_cut.intents.len()), (1, 1));
        let seed_record = verify_mutation(&base, &base_cut, &seed_mutation, &seed_row).await;

        let mut foreign = claim.clone();
        foreign.head.nonce = uuid::Uuid::new_v4();
        assert!(fixture.append_storage(&foreign).await.is_none());
        assert_eq!(fixture.trace.puts(), before);

        let appended = Mutation::new(&stock_storage, "attached-winner");
        let row = appended
            .publish(fixture.append_storage(&claim).await.unwrap())
            .await
            .unwrap();
        assert!(fixture.append_storage(&claim).await.is_none());
        let fresh = fixture.selected_reader().await;
        let store = shared_selector::store(fresh.clone());
        let current = current_cut(&fresh).await;
        assert_eq!(current.token.logical_sequence(), 2);
        assert_eq!((current.receipts.len(), current.intents.len()), (2, 2));
        assert_eq!(read_cut(&store, seed_token).await, base_cut);
        assert!(
            shared_selector::catalog(fresh.clone())
                .get_catalog(mutation.name)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            verify_mutation(&fresh, &current, &seed_mutation, &seed_row).await,
            seed_record
        );
        let appended_record = verify_mutation(&fresh, &current, &appended, &row).await;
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
