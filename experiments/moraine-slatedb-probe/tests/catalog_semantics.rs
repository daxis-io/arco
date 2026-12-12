//! Format-9 catalog semantics used by the bounded journal contract.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "small deterministic catalog contract test"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arco_catalog::{
    ArcoStateAdmin, CATALOG_PARQUET_PROJECTION_CONSUMER_ID, CatalogProjectionNotifier,
    ControlCatalogAuthority, ControlMvpStateStore, ProjectionIntentV1,
    RegisterTableInSchemaRequest, StateScope, StateToken, WriteOptions,
};
use arco_core::{MemoryBackend, ScopedStorage};
use bytes::Bytes;
use moraine_slatedb_probe::ProbeError;
use moraine_slatedb_probe::journal::{Change, JournalAuthority, RevisionToken};
use moraine_slatedb_probe::oracle::ArcoOracle;

const TENANT: &str = "journal-contract-tenant";
const WORKSPACE: &str = "format-9-semantics";

#[derive(Default)]
struct RecordingNotifier {
    intents: Mutex<Vec<ProjectionIntentV1>>,
}

impl RecordingNotifier {
    fn len(&self) -> usize {
        self.intents.lock().expect("notifier lock").len()
    }

    fn last(&self) -> ProjectionIntentV1 {
        self.intents
            .lock()
            .expect("notifier lock")
            .last()
            .cloned()
            .expect("last intent")
    }
}

impl CatalogProjectionNotifier for RecordingNotifier {
    fn notify(&self, intent: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        self.intents
            .lock()
            .expect("notifier lock")
            .push(intent.clone());
        Ok(())
    }
}

fn table_request(name: &str) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.to_string(),
        description: Some(format!("contract table {name}")),
        location: Some(format!("memory://contract/{name}")),
        format: Some("delta".to_string()),
        table_type: Some("EXTERNAL".to_string()),
        properties: None,
        columns: Vec::new(),
    }
}

async fn current_token(store: &ControlMvpStateStore) -> StateToken {
    store.current_state_token().await.expect("current token")
}

fn assert_intent(intent: &ProjectionIntentV1, scope: &StateScope, token: &StateToken) {
    assert_eq!(
        intent.contract_version(),
        ProjectionIntentV1::CONTRACT_VERSION
    );
    assert_eq!(
        intent.projection_kind(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID
    );
    assert_eq!(intent.source_scope(), scope);
    assert_eq!(intent.source_logical_sequence(), token.logical_sequence());
    assert_eq!(
        intent.source_authority_manifest_id(),
        token.authority_manifest_id()
    );
    assert!(!intent.payload().is_empty());
}

fn journal_put(key: &str, value: &str) -> Change {
    Change::Put {
        key: key.to_string(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }
}

fn journal_state(journal: &JournalAuthority, token: &RevisionToken) -> BTreeMap<String, String> {
    journal
        .read_at(token)
        .expect("journal exact state")
        .into_iter()
        .map(|(key, value)| {
            (
                key,
                String::from_utf8(value.to_vec()).expect("journal table id"),
            )
        })
        .collect()
}

async fn authority_state(
    oracle: &ArcoOracle,
    token: &StateToken,
    schema_id: &str,
) -> BTreeMap<String, String> {
    oracle
        .scan_tables_at(token, schema_id)
        .await
        .expect("authority exact state")
        .into_iter()
        .map(|entry| (entry.name, entry.row.id))
        .collect()
}

fn journal_rename(
    journal: &JournalAuthority,
    request_id: &str,
    old: &str,
    new: &str,
) -> Result<moraine_slatedb_probe::journal::CommitResult, ProbeError> {
    let token = journal.latest_token()?;
    let state = journal.read_at(&token)?;
    let value = state
        .get(old)
        .cloned()
        .ok_or_else(|| ProbeError::Invariant(format!("journal table {old} is missing")))?;
    if state.contains_key(new) {
        return Err(ProbeError::Invariant(format!(
            "journal table name {new} is already occupied"
        )));
    }
    journal.commit(
        request_id,
        vec![
            Change::Delete {
                key: old.to_string(),
            },
            Change::Put {
                key: new.to_string(),
                value,
            },
        ],
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn format9_rename_replay_conflict_and_intent_contract_are_aligned() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
        .expect("scoped storage");
    let scope = StateScope::new(TENANT, WORKSPACE, "catalog");
    let notifier = Arc::new(RecordingNotifier::default());
    let authority = ControlCatalogAuthority::new(storage.clone(), scope.clone())
        .expect("authority")
        .with_projection_notifier(notifier.clone());
    let state_store =
        ControlMvpStateStore::new(storage.clone(), scope.clone()).expect("state store");
    let oracle = ArcoOracle::open(&storage, &scope).expect("oracle");
    let journal = JournalAuthority::new("format-9-semantic-journal", 8).expect("journal");

    authority
        .create_catalog("probe", None, WriteOptions::default())
        .await
        .expect("catalog");
    let schema = authority
        .create_schema("probe", "hot", None, WriteOptions::default())
        .await
        .expect("schema");
    let orders = authority
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("orders"),
            WriteOptions::with_idempotency("orders-create"),
        )
        .await
        .expect("orders");
    let customers = authority
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("customers"),
            WriteOptions::with_idempotency("customers-create"),
        )
        .await
        .expect("customers");
    let before_rename = current_token(&state_store).await;
    let journal_orders = journal
        .commit("orders-create", vec![journal_put("orders", &orders.id)])
        .expect("journal orders");
    let journal_customers = journal
        .commit(
            "customers-create",
            vec![journal_put("customers", &customers.id)],
        )
        .expect("journal customers");
    assert_eq!(
        journal_state(&journal, &journal_customers.token),
        authority_state(&oracle, &before_rename, &schema.id).await
    );
    let intents_before_rename = notifier.len();
    assert_eq!(intents_before_rename, 4);
    assert_intent(&notifier.last(), &scope, &before_rename);

    // A replay returns the original result without a new revision or intent.
    let replay = authority
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("orders"),
            WriteOptions::with_idempotency("orders-create"),
        )
        .await
        .expect("idempotent replay");
    assert_eq!(replay.id, orders.id);
    assert_eq!(current_token(&state_store).await, before_rename);
    assert_eq!(notifier.len(), intents_before_rename);
    let journal_replay = journal
        .commit("orders-create", vec![journal_put("orders", &orders.id)])
        .expect("journal idempotent replay");
    assert!(journal_replay.duplicate);
    assert_eq!(journal_replay.token, journal_orders.token);

    // Reusing the key for a different mutation fails closed without a commit.
    let changed_replay = authority
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("different"),
            WriteOptions::with_idempotency("orders-create"),
        )
        .await;
    assert!(changed_replay.is_err());
    assert_eq!(current_token(&state_store).await, before_rename);
    assert_eq!(notifier.len(), intents_before_rename);
    assert!(
        journal
            .commit("orders-create", vec![journal_put("orders", "different")])
            .is_err()
    );
    assert_eq!(
        journal_state(&journal, &journal_customers.token),
        authority_state(&oracle, &before_rename, &schema.id).await
    );

    // A rename onto an occupied name fails without changing the exact state.
    let collision = authority
        .rename_table(
            "probe",
            "hot",
            "orders",
            "customers",
            WriteOptions::with_idempotency("orders-collision"),
        )
        .await;
    assert!(collision.is_err());
    assert_eq!(current_token(&state_store).await, before_rename);
    assert_eq!(notifier.len(), intents_before_rename);
    let journal_collision = journal_rename(&journal, "orders-collision", "orders", "customers");
    assert!(journal_collision.is_err());
    assert_eq!(
        journal.latest_token().expect("journal token"),
        journal_customers.token
    );

    let renamed = authority
        .rename_table(
            "probe",
            "hot",
            "orders",
            "orders_v2",
            WriteOptions::with_idempotency("orders-rename"),
        )
        .await
        .expect("rename");
    assert_eq!(renamed.id, orders.id);
    let after_rename = current_token(&state_store).await;
    assert_eq!(
        after_rename.logical_sequence(),
        before_rename.logical_sequence() + 1
    );
    assert_intent(&notifier.last(), &scope, &after_rename);
    assert_eq!(notifier.len(), intents_before_rename + 1);
    let journal_renamed =
        journal_rename(&journal, "orders-rename", "orders", "orders_v2").expect("journal rename");
    assert_eq!(
        journal_state(&journal, &journal_customers.token),
        authority_state(&oracle, &before_rename, &schema.id).await
    );
    assert_eq!(
        journal_state(&journal, &journal_renamed.token),
        authority_state(&oracle, &after_rename, &schema.id).await
    );

    // Exact reads preserve the pre-rename name, while the new cut has only the
    // stable-id-preserving destination name.
    assert_eq!(
        oracle
            .lookup_at(&before_rename, &schema.id, "orders")
            .await
            .expect("old exact name")
            .expect("old exact row")
            .id,
        orders.id
    );
    assert!(
        oracle
            .lookup_at(&before_rename, &schema.id, "orders_v2")
            .await
            .expect("new name absent before rename")
            .is_none()
    );
    assert!(
        oracle
            .lookup_at(&after_rename, &schema.id, "orders")
            .await
            .expect("old name absent after rename")
            .is_none()
    );
    assert_eq!(
        oracle
            .lookup_at(&after_rename, &schema.id, "orders_v2")
            .await
            .expect("new exact name")
            .expect("new exact row")
            .id,
        orders.id
    );
    assert_eq!(
        oracle
            .lookup_at(&after_rename, &schema.id, "customers")
            .await
            .expect("unrelated exact name")
            .expect("customer row")
            .id,
        customers.id
    );
}
