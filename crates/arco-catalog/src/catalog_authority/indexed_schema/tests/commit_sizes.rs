#![allow(clippy::print_stdout)]

use super::*;
use crate::authz::formats::{FormatAccess, load_format_gate};
use crate::catalog_authority::{
    CATALOG_KIND, CatalogRecordV1, OBJECT_KEY_TAG, SCHEMA_KIND, SchemaRecordV1,
    create_schema as interpret_create, name_index_key, object_key,
};
use arco_core::ReplayBinding;
use arco_indexed_state::{HEAD, head_frame};
use serde::{Deserialize, de::IgnoredAny};

const NOW: i64 = 1_700_000_000_000;
const HEAD_LIMIT: usize = 256 * 1024;
const VALUE_LIMIT: usize = 2048;

type FixtureRows = BTreeMap<String, (Vec<u8>, Option<i64>)>;

struct Fixture {
    storage: ScopedStorage,
    authority: Authority,
    identity: WriteIdentity,
    scope: StateScope,
}

impl Fixture {
    async fn new() -> Self {
        let storage =
            ScopedStorage::new_metastore_scoped(Arc::new(Backend::default()), &scope()).unwrap();
        let marker = FormatCapabilityMarkerV1::new(
            storage.scope(),
            MarkerAttestation {
                attested_by: "test".into(),
                drain_attestation: "isolated indexed fixture".into(),
                attested_at_ms: NOW,
            },
        )
        .unwrap();
        publish_format_marker(&storage, &marker).await.unwrap();
        let gate = load_format_gate(&storage, FormatAccess::Write)
            .await
            .unwrap();
        let caller = CatalogCaller::new("alice", scope(), Some(binding()));
        let identity = WriteIdentity::resolve_with(storage.scope(), Some(&caller), || {
            std::future::ready(Ok(gate))
        })
        .await
        .unwrap();
        let authority = Authority::new_framed(storage.clone());
        let scope = StateScope::from_authority_scope(storage.scope(), "catalog").unwrap();
        Self {
            storage,
            authority,
            identity,
            scope,
        }
    }

    fn binding(&self, command: &FrozenMutation) -> ReplayBinding {
        self.identity
            .record_binding(command.family, &command.digest)
            .unwrap()
            .unwrap()
            .binding()
            .clone()
    }

    async fn packed(&self, rows: FixtureRows) -> Bytes {
        self.authority
            .initialize_history_fixture(rows)
            .await
            .unwrap();
        self.authority.pack().await.unwrap();
        let head = self.head().await;
        assert!(
            head_frame::inline_pages_fixture(&head)
                .unwrap()
                .1
                .is_empty()
        );
        head
    }

    async fn head(&self) -> Bytes {
        self.storage.get_raw(HEAD).await.unwrap()
    }

    async fn restore(&self, head: &Bytes) {
        self.storage
            .put_raw(HEAD, head.clone(), WritePrecondition::None)
            .await
            .unwrap();
    }

    async fn seed(&self, count: usize, history: bool) -> Bytes {
        let mut rows = FixtureRows::new();
        let mut sequence = 0;
        for (raw, bytes) in schema_fixture_rows(count).unwrap() {
            if history && raw.starts_with(&[OBJECT_KEY_TAG]) {
                sequence += 1;
                let (command, response) = if raw.starts_with(&[OBJECT_KEY_TAG, CATALOG_KIND]) {
                    let catalog: CatalogRecordV1 = serde_json::from_slice(&bytes).unwrap();
                    let command = self.freeze(
                        "create_catalog",
                        &catalog.id,
                        &FrozenCommand::CreateCatalog {
                            id: catalog.id.clone(),
                            name: catalog.name.clone(),
                            description: None,
                            properties: None,
                            storage_root: None,
                        },
                    );
                    (command, MutationResponseV1::Catalog(catalog))
                } else {
                    let schema: SchemaRecordV1 = serde_json::from_slice(&bytes).unwrap();
                    let command = self.frozen(&schema.id, &schema.name, None);
                    (command, MutationResponseV1::Schema(schema))
                };
                let source = CommitSource {
                    scope: self.scope.clone(),
                    sequence,
                    manifest_id: format!("{sequence:064x}"),
                };
                let records =
                    records(&command, &response, &source, &self.binding(&command)).unwrap();
                rows.insert(
                    key(&command.receipt_key),
                    (records.receipt, Some(records.expiry)),
                );
                rows.insert(records.intent_key, (records.intent, None));
            }
            rows.insert(key(&raw), (bytes.to_vec(), None));
        }
        assert_eq!(rows.len(), (count + 1) * if history { 4 } else { 2 });
        self.packed(rows).await
    }

    fn frozen(&self, id: &str, name: &str, description: Option<String>) -> FrozenMutation {
        let command = FrozenCommand::CreateSchema {
            id: id.into(),
            catalog: "parent".into(),
            name: name.into(),
            description,
            properties: None,
            storage_root: None,
        };
        self.freeze("create_schema", id, &command)
    }

    fn freeze(&self, family: &'static str, id: &str, command: &FrozenCommand) -> FrozenMutation {
        let mut frozen =
            freeze_mutation(family, command, WriteOptions::with_idempotency(id)).unwrap();
        frozen.occurred_at_ms = NOW;
        frozen.actor = "alice".into();
        let (securable, privilege) = if family == "create_schema" {
            ("CATALOG:parent-id", "CREATE_SCHEMA")
        } else {
            ("METASTORE:indexed-catalog", "CREATE_CATALOG")
        };
        frozen.decision_audit = Some(Box::new(DecisionAuditRecord::new_fixture(
            "01HF7YAT000000000000000000",
            chrono::DateTime::from_timestamp_millis(NOW).unwrap(),
            DecisionAuditKind::Allow,
            DecisionAuditFields {
                scope: DecisionAuditScope::new(self.storage.scope()),
                request_id: "00000000-0000-7000-8000-000000000000".into(),
                principal: "alice".into(),
                securable: securable.into(),
                privilege: privilege.into(),
                reason: "requirements_satisfied".into(),
                allow_via: Some("v2".into()),
                watermark: "granted".into(),
                identity_cut: None,
                operation: family.into(),
            },
        )));
        frozen
    }

    async fn publish(
        &self,
        start: usize,
        count: usize,
        grouped: bool,
        limits: bool,
    ) -> std::result::Result<usize, String> {
        let mut txn = self.authority.begin_points().await.unwrap();
        let source = CommitSource {
            scope: self.scope.clone(),
            sequence: txn.revision(),
            manifest_id: txn.logical_id().to_string(),
        };
        for number in start..start + count {
            let id = format!("00000000-0000-7000-8000-{number:012x}");
            let name = if limits {
                format!("{}{number:06}", "x".repeat(249))
            } else {
                format!("new_{number:06}")
            };
            let mut command = self.frozen(&id, &name, None);
            if limits {
                let binding = self.binding(&command);
                let response = MutationResponseV1::Schema(SchemaRecordV1 {
                    version: crate::catalog_authority::owned_record_version(Some("alice")),
                    id: id.clone(),
                    catalog_id: "parent-id".into(),
                    name: name.clone(),
                    description: Some(String::new()),
                    properties: None,
                    storage_root: None,
                    created_at: NOW,
                    updated_at: NOW,
                    owner_principal_id: Some("alice".into()),
                });
                let len = records(&command, &response, &source, &binding)
                    .unwrap()
                    .receipt
                    .len();
                command = self.frozen(&id, &name, Some("x".repeat(VALUE_LIMIT - len)));
            }
            let FrozenCommand::CreateSchema { description, .. } = &command.command else {
                unreachable!()
            };
            validate_name(&name, "schema").unwrap();

            let owner = self.identity.owner_for_create();
            let response = if grouped {
                // Names and keys are distinct and absent in this isolated packed fixture.
                stage_schema(
                    &mut FreshRows(&mut txn),
                    &id,
                    "parent-id".into(),
                    &name,
                    description.clone(),
                    None,
                    None,
                    NOW,
                    owner.as_deref(),
                )
                .await
            } else {
                assert!(
                    load_receipt(&mut txn, &command.receipt_key)
                        .await
                        .unwrap()
                        .is_none()
                );
                interpret_create(
                    &mut txn,
                    &id,
                    "parent",
                    &name,
                    description.clone(),
                    None,
                    None,
                    NOW,
                    owner.as_deref(),
                )
                .await
            }
            .map_err(stage_refusal)?;
            let binding = self.binding(&command);
            let records = records(&command, &response, &source, &binding).unwrap();
            if limits {
                assert_eq!(records.receipt.len(), VALUE_LIMIT);
            }
            txn.put_with_expiry(&key(&command.receipt_key), records.receipt, records.expiry)
                .await
                .map_err(engine_refusal)?;
            if !grouped {
                txn.assert_absent(&records.intent_key).await.unwrap();
            }
            txn.put(&records.intent_key, records.intent)
                .await
                .map_err(engine_refusal)?;
        }
        let (result, work) = txn.publish_tracked_at(NOW).await;
        result.map_err(engine_refusal)?;
        assert_eq!(work.put_attempts, 1);
        Ok(usize::try_from(work.put_bytes).unwrap())
    }
}

// The single-command writer owns admission and publication. The grouped probe
// uses the same production schema interpreter and record codecs with four puts
// per command, dropping per-command reads for known-new fixture keys.
struct FreshRows<'a>(&'a mut PointTxn);

impl SchemaPointTxn for FreshRows<'_> {
    async fn point_get(&mut self, _: &[u8]) -> Result<Option<VersionedValue>> {
        Ok(None)
    }

    async fn point_assert_absent(&mut self, _: &[u8]) -> Result<()> {
        Ok(())
    }

    async fn point_put(&mut self, key: &[u8], value: Bytes) -> Result<()> {
        self.0.point_put(key, value).await
    }
}

fn stage_refusal(error: CatalogError) -> String {
    match error {
        CatalogError::MaintenanceBackpressure { message } => message,
        other => panic!("unexpected schema staging failure: {other}"),
    }
}

fn engine_refusal(error: Error) -> String {
    match error {
        Error::Backpressure(message) => message.into(),
        other => panic!("unexpected engine failure: {other}"),
    }
}

struct Records {
    receipt: Vec<u8>,
    expiry: i64,
    intent_key: String,
    intent: Vec<u8>,
}

fn records(
    command: &FrozenMutation,
    response: &MutationResponseV1,
    source: &CommitSource,
    binding: &ReplayBinding,
) -> Result<Records> {
    let (receipt, expiry, audit) = commit_record_bytes(
        command,
        response,
        source,
        Some(binding),
        ReceiptLifetime::default(),
    )?;
    let intent = ProjectionIntentV1::from_source(
        command.operation_id.clone(),
        CATALOG_PARQUET_PROJECTION_CONSUMER_ID.into(),
        source.scope.clone(),
        source.sequence,
        source.manifest_id.clone(),
        audit.to_vec(),
    )?;
    Ok(Records {
        receipt: receipt.to_vec(),
        expiry,
        intent_key: format!("outbox/{}", intent.intent_id()),
        intent: encode_indexed_audit_intent(&intent)?.to_vec(),
    })
}

#[derive(Deserialize)]
enum MeasuredPage {
    Leaf(Vec<(String, IgnoredAny)>),
    Branch(Vec<IgnoredAny>),
}

fn sample(
    case: &str,
    action: &str,
    commands: usize,
    before: &Bytes,
    after: &Bytes,
    sent: usize,
) -> String {
    let (_, old) = head_frame::inline_pages_fixture(before).unwrap();
    let (canonical, pages) = head_frame::inline_pages_fixture(after).unwrap();
    let inline: usize = pages.values().map(Vec::len).sum();
    assert_eq!(after.len(), sent);
    assert!(canonical <= HEAD_LIMIT && inline < sent && sent <= HEAD_LIMIT);
    assert!(old.keys().all(|digest| pages.contains_key(digest)));
    // Attribute whole leaves. A leaf straddling two key families has its own column.
    let receipt_prefix = key(&[crate::catalog_authority::IDEMPOTENCY_KEY_TAG]);
    let mut split = [0; 5];
    for (digest, bytes) in &pages {
        if old.contains_key(digest) {
            continue;
        }
        let kind = match serde_json::from_slice(bytes).unwrap() {
            MeasuredPage::Branch(children) => {
                assert!(!children.is_empty());
                3
            }
            MeasuredPage::Leaf(rows) => {
                let mut families = rows.iter().map(|name_and_cell| {
                    let name = &name_and_cell.0;
                    if name.starts_with("outbox/") {
                        2
                    } else {
                        usize::from(name.starts_with(&receipt_prefix))
                    }
                });
                let first = families.next().unwrap();
                if families.all(|kind| kind == first) {
                    first
                } else {
                    4
                }
            }
        };
        *split.get_mut(kind).unwrap() += bytes.len();
    }
    let new: usize = split.iter().sum();
    assert!(new > 0);
    assert_eq!(new + old.values().map(Vec::len).sum::<usize>(), inline);
    let [catalog, receipt, intent, branch, mixed] = split;
    let per_command = |bytes| {
        f64::from(u32::try_from(bytes).unwrap()) / f64::from(u32::try_from(commands).unwrap())
    };
    format!(
        "{case} {action} {commands} {sent} {canonical} {inline} {new} {catalog} {receipt} {intent} {branch} {mixed} {:.1} {:.1} {:.1}",
        per_command(sent),
        per_command(sent - before.len()),
        per_command(new),
    )
}

async fn measure_case(count: usize, history: bool, output: &mut Vec<String>) {
    let fixture = Fixture::new().await;
    let packed = fixture.seed(count, history).await;
    let case = format!("{count}/{}", if history { "history" } else { "empty" });
    let mut before = packed.clone();
    let mut commits = 0;
    let refusal = loop {
        match fixture.publish(commits, 1, false, false).await {
            Ok(sent) => {
                commits += 1;
                let after = fixture.head().await;
                output.push(sample(
                    &case,
                    &format!("single-{commits}"),
                    1,
                    &before,
                    &after,
                    sent,
                ));
                before = after;
                assert!(commits <= 8);
            }
            Err(reason) => break reason,
        }
    };
    assert!(commits > 0);
    assert!(refusal.starts_with("HEAD byte limit") || refusal.starts_with("revision tail full"));
    assert_eq!(fixture.head().await, before);
    output.push(format!(
        "{case} window {commits} packed_head={} refused={refusal}",
        packed.len()
    ));

    let mut best = None;
    for commands in 1..=9 {
        fixture.restore(&packed).await;
        match fixture.publish(0, commands, true, false).await {
            Ok(sent) => {
                let after = fixture.head().await;
                let row = sample(&case, "group", commands, &packed, &after, sent);
                if matches!(commands, 2 | 4) {
                    output.push(row.clone());
                }
                best = Some((commands, row));
            }
            Err(reason) => {
                assert_eq!(fixture.head().await, packed);
                assert!(
                    reason.starts_with("HEAD byte limit") || reason == "point operation budget"
                );
                if matches!(commands, 2 | 4) || commands == 9 {
                    output.push(format!("{case} group {commands} refused={reason}"));
                }
            }
        }
    }
    let (max, row) = best.unwrap();
    assert!(max <= 8);
    output.push(row.replacen(" group ", " group-max ", 1));
}

#[tokio::test]
#[ignore = "run in the indexed protocol job"]
async fn indexed_commit_size_matrix() {
    let started = Instant::now();
    let mut output = Vec::new();
    for count in [100, 1_000, 100_000] {
        for history in [false, true] {
            measure_case(count, history, &mut output).await;
        }
    }
    let fixture = Fixture::new().await;
    let packed = fixture.seed(1_000, true).await;
    let sent = fixture.publish(0, 1, false, true).await.unwrap();
    output.push(sample(
        "1000/history-limits",
        "single-1",
        1,
        &packed,
        &fixture.head().await,
        sent,
    ));
    println!(
        "\nmeasured in memory (bytes)\ncase action cmds HEAD canonical inline new catalog receipt intent branch mixed HEAD/cmd growth/cmd new/cmd\n{}\nmeasured in {:.2}s",
        output.join("\n"),
        started.elapsed().as_secs_f64(),
    );
}

#[tokio::test]
#[ignore = "run in the indexed protocol job"]
async fn one_schema_commit_can_exceed_empty_head_byte_limit() {
    let fixture = Fixture::new().await;
    let id = "00000000-0000-7000-8000-000000000000";
    let name = format!("{}000000", "x".repeat(249));
    let command = fixture.frozen(id, &name, None);
    let mut rows: FixtureRows = schema_fixture_rows(0)
        .unwrap()
        .into_iter()
        .map(|(raw, bytes)| (key(&raw), (bytes.to_vec(), None)))
        .collect();
    // Fill four disjoint leaves with maximum-size physical keys and values.
    // These opaque neighbors isolate HEAD capacity from the catalog data distribution.
    for (prefix, count) in [
        (key(&object_key(SCHEMA_KIND, id)), 15),
        (
            key(&name_index_key(SCHEMA_KIND, Some("parent-id"), &name)),
            15,
        ),
        (key(&command.receipt_key), 16),
        (format!("outbox/{}", command.operation_id), 16),
    ] {
        for i in 0..count {
            let neighbor = format!("{prefix}{i:02}{}", "x".repeat(1024 - prefix.len() - 2));
            rows.insert(neighbor, (vec![b'x'; VALUE_LIMIT], None));
        }
    }
    let packed = fixture.packed(rows).await;
    let result = fixture.publish(0, 1, false, true).await;
    assert_eq!(fixture.head().await, packed);
    let refusal = result.unwrap_err();
    assert!(refusal.starts_with("HEAD byte limit"), "{refusal}");
    println!(
        "isolated single at empty HEAD, packed_head={}, refused={refusal}",
        packed.len()
    );
}
