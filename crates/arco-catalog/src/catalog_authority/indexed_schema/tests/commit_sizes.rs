#![allow(clippy::print_stdout)]

use super::*;
use crate::authz::formats::{FormatAccess, load_format_gate};
use crate::catalog_authority::{
    CATALOG_KIND, CatalogRecordV1, OBJECT_KEY_TAG, SCHEMA_KIND, SchemaRecordV1,
    create_schema as interpret_create, name_index_key, object_key,
};
use arco_core::ReplayBinding;
use arco_core::storage::StorageBackend as _;
use arco_indexed_state::{HEAD, Successor, head_frame};
use serde::{Deserialize, de::IgnoredAny};

const NOW: i64 = 1_700_000_000_000;
const HEAD_LIMIT: usize = 256 * 1024;
const VALUE_LIMIT: usize = 2048;
const FULL: usize = 16;
// An engine split leaves 8 and 9 entries. Use 12 as a midpoint between
// recently split and full pages, for both leaves and branch fanout.
const ORGANIC: usize = 12;

#[derive(Clone, Copy)]
enum Names {
    Adjacent,
    Scattered(usize),
    /// Distinct names spread over all seeded names, for long runs.
    Spread(usize),
    Limits,
}

impl Names {
    fn name(self, number: usize) -> String {
        match self {
            Self::Adjacent => format!("new_{number:06}"),
            Self::Scattered(schemas) => {
                // Rotate through nine evenly spaced gaps within the seeded names.
                let slot = (2 * (5 * number % 9) + 1) * schemas / 18;
                format!("existing_{slot:06}a")
            }
            Self::Spread(schemas) => {
                format!("existing_{:06}b{number:04}", number * 7_919 % schemas)
            }
            Self::Limits => format!("{}{number:06}", "x".repeat(249)),
        }
    }
}

type FixtureRows = BTreeMap<String, (Vec<u8>, Option<i64>)>;

struct Fixture {
    backend: Arc<Backend>,
    storage: ScopedStorage,
    authority: Authority,
    identity: WriteIdentity,
    scope: StateScope,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Arc::new(Backend::default());
        let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope()).unwrap();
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
            backend,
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

    async fn packed(&self, rows: FixtureRows, fill: usize) -> Bytes {
        self.authority
            .initialize_history_fixture(rows, fill)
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

    fn rows(&self, count: usize, history: bool) -> FixtureRows {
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
        rows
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

    async fn stage(
        &self,
        txn: &mut PointTxn,
        numbers: std::ops::Range<usize>,
        names: Names,
        grouped: bool,
    ) -> std::result::Result<(), String> {
        let source = CommitSource {
            scope: self.scope.clone(),
            sequence: txn.revision(),
            manifest_id: txn.logical_id().to_string(),
        };
        for number in numbers {
            let id = format!("00000000-0000-7000-8000-{number:012x}");
            let name = names.name(number);
            let limits = matches!(names, Names::Limits);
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
                    &mut FreshRows(txn),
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
                    load_receipt(txn, &command.receipt_key)
                        .await
                        .unwrap()
                        .is_none()
                );
                interpret_create(
                    txn,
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
        Ok(())
    }
}

async fn publish(txn: PointTxn) -> std::result::Result<usize, String> {
    let (result, work) = txn.publish_tracked_at(NOW).await;
    result.map_err(engine_refusal)?;
    assert_eq!(work.put_attempts, 1);
    Ok(usize::try_from(work.put_bytes).unwrap())
}

// The single-command writer owns admission and publication. The grouped probe
// uses the same production schema interpreter and record codecs with four puts
// per command, dropping per-command reads for known-new fixture keys.
// With production reads, the 32-operation budget admits three creates.
// Larger groups show byte capacity only.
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

fn stored_fits(sizes: &head_frame::Comparison) -> bool {
    assert!(sizes.framing_bytes <= 64 * 1024 + 12);
    sizes.framed_bytes <= HEAD_LIMIT
}

async fn measure_window(
    fixture: &Fixture,
    packed: &Bytes,
    case: &str,
    names: Names,
    output: &mut Vec<String>,
) -> (usize, usize) {
    let mut before = packed.clone();
    let mut measured = 0;
    let mut stored = 0;
    let mut continuation: Option<Successor> = None;
    for number in 0..8 {
        let shadow = continuation.is_some();
        let mut txn = match continuation.take() {
            Some(next) => fixture.authority.begin_successor(next).unwrap(),
            None => fixture.authority.begin_points().await.unwrap(),
        };
        fixture
            .stage(&mut txn, number..number + 1, names, false)
            .await
            .unwrap();
        let (sizes, next) = txn.preview_framed_fixture(NOW).unwrap();
        if shadow {
            output.push(format!(
                "{case} computed-single-{} canonical={} framed={}",
                number + 1,
                sizes.json_bytes,
                sizes.framed_bytes
            ));
        }
        if !shadow {
            match publish(txn).await {
                Ok(sent) => {
                    assert_eq!(sent, sizes.framed_bytes);
                    measured += 1;
                    let after = fixture.head().await;
                    output.push(sample(
                        case,
                        &format!("single-{measured}"),
                        1,
                        &before,
                        &after,
                        sent,
                    ));
                    before = after;
                }
                Err(reason) => {
                    assert_eq!(fixture.head().await, before);
                    assert!(reason.starts_with("HEAD byte limit"), "{reason}");
                    output.push(format!(
                        "{case} window {measured} refused={reason} canonical={} framed={}",
                        sizes.json_bytes, sizes.framed_bytes
                    ));
                }
            }
        }
        if !stored_fits(&sizes) {
            break;
        }
        stored += 1;
        if measured < stored {
            continuation = Some(next);
        }
    }
    if measured == 8 {
        let mut txn = fixture.authority.begin_points().await.unwrap();
        fixture.stage(&mut txn, 8..9, names, false).await.unwrap();
        let reason = publish(txn).await.unwrap_err();
        assert!(reason.starts_with("revision tail full"), "{reason}");
        assert_eq!(fixture.head().await, before);
        output.push(format!("{case} window 8 refused={reason}"));
    }
    (measured, stored)
}

async fn measure_groups(
    fixture: &Fixture,
    packed: &Bytes,
    case: &str,
    names: Names,
    output: &mut Vec<String>,
) -> (usize, usize) {
    let mut measured = 0;
    let mut stored = 0;
    for commands in 1..=9 {
        fixture.restore(packed).await;
        let mut txn = fixture.authority.begin_points().await.unwrap();
        if let Err(reason) = fixture.stage(&mut txn, 0..commands, names, true).await {
            assert_eq!(commands, 9);
            assert_eq!(reason, "point operation budget");
            output.push(format!("{case} group {commands} refused={reason}"));
            break;
        }
        let (sizes, _) = txn.preview_framed_fixture(NOW).unwrap();
        let fits = stored_fits(&sizes);
        if fits {
            stored = commands;
        }
        match publish(txn).await {
            Ok(sent) => {
                assert_eq!(sent, sizes.framed_bytes);
                measured = commands;
                let after = fixture.head().await;
                output.push(sample(case, "group", commands, packed, &after, sent));
            }
            Err(reason) => {
                assert_eq!(fixture.head().await, *packed);
                assert!(reason.starts_with("HEAD byte limit"), "{reason}");
                output.push(format!(
                    "{case} group {commands} refused={reason} canonical={} framed={} stored-fit={fits}",
                    sizes.json_bytes, sizes.framed_bytes
                ));
            }
        }
    }
    (measured, stored)
}

async fn measure_case(
    fixture: &Fixture,
    packed: &Bytes,
    case: &str,
    names: Names,
    output: &mut Vec<String>,
) {
    fixture.restore(packed).await;
    let (window, stored_window) = measure_window(fixture, packed, case, names, output).await;
    let (group, stored_group) = measure_groups(fixture, packed, case, names, output).await;
    output.push(format!(
        "capacity {case} {window} {stored_window} {group} {stored_group}"
    ));
}

/// Requests and bytes of creates or maintenance, as the backend saw them.
#[derive(Default)]
struct Requests {
    put: u64,
    get: u64,
    written: u64,
    read: u64,
    /// Object ranges by what they hold, and those read again in one operation.
    ranges: BTreeMap<&'static str, u64>,
}

impl Requests {
    async fn add(&mut self, backend: &Backend) {
        let mut seen = std::collections::BTreeSet::new();
        let ranges = std::mem::take(&mut *backend.ranges.lock().unwrap());
        for (path, range) in ranges {
            let size = backend.inner.head(&path).await.unwrap().unwrap().size;
            let kind = if path.contains("/packs/") {
                match (range.start, range.end) {
                    (0, end) if end == size => "whole",
                    (0, _) => "index",
                    _ => "page",
                }
            } else if path.contains("/pages/") {
                "page"
            } else if path.contains("checkpoint") || path.contains("archive") {
                "checkpoint"
            } else {
                "other"
            };
            *self.ranges.entry(kind).or_default() += 1;
            if !seen.insert((path, range.start)) {
                *self.ranges.entry("repeated").or_default() += 1;
            }
        }
        let [bounded, range, get, head, put, read, written] = backend.counts.snapshot();
        self.put += put;
        self.get += bounded + range + get + head;
        self.written += written;
        self.read += read;
    }

    fn per_create(&self, creates: usize) -> String {
        let creates = f64::from(u32::try_from(creates).unwrap());
        let each = |total| f64::from(u32::try_from(total).unwrap()) / creates;
        format!(
            "PUT={:.2} GET={:.2} written={:.0} read={:.0} ranges[{}]",
            each(self.put),
            each(self.get),
            each(self.written),
            each(self.read),
            self.ranges
                .iter()
                .map(|(kind, count)| format!("{kind}={:.2}", each(*count)))
                .collect::<Vec<_>>()
                .join(" ")
        )
    }
}

/// Creates schemas past the 16 packs that HEAD can list. Maintenance runs only when
/// a create is refused for space, and the refused attempt counts as create work.
async fn sustain(
    fixture: &Fixture,
    case: &str,
    names: Names,
    creates: usize,
    group: usize,
    output: &mut Vec<String>,
) {
    let old = pack_sizes(fixture).await;
    let mut create = Requests::default();
    let mut maintenance = Requests::default();
    let mut runs = 0;
    let mut revisions = 0;
    let mut done = 0;
    while done < creates {
        reset(fixture);
        let mut txn = fixture.authority.begin_points().await.unwrap();
        assert_eq!(group, 1);
        fixture
            .stage(&mut txn, done..done + 1, names, false)
            .await
            .unwrap();
        let staged = 1;
        let (result, _) = txn.publish_tracked_at(NOW).await;
        create.add(&fixture.backend).await;
        match result {
            Ok(_) => {
                revisions += 1;
                done += staged;
            }
            Err(Error::Backpressure(_)) => {
                reset(fixture);
                fixture.authority.pack_with_checkpoint().await.unwrap();
                maintenance.add(&fixture.backend).await;
                runs += 1;
            }
            Err(error) => panic!("unexpected publication failure: {error}"),
        }
    }
    let mut sizes = pack_sizes(fixture).await;
    sizes.retain(|path, _| !old.contains_key(path));
    let mut sizes: Vec<_> = sizes.into_values().collect();
    sizes.sort_unstable();
    let packs = sizes.len();
    assert!(packs > 16, "{case}: only {packs} packs");
    let count = |value| f64::from(u32::try_from(value).unwrap());
    output.push(format!(
        "sustained {case} creates={done} revisions={revisions} packs={packs} maintenance={runs} creates/pack={:.2} | create {} | maintenance {}",
        count(done) / count(packs),
        create.per_create(done),
        maintenance.per_create(done),
    ));
    output.push(format!(
        "pack bytes {case} smallest={} median={} largest={}",
        sizes[0],
        sizes[packs / 2],
        sizes[packs - 1]
    ));
}

async fn pack_sizes(fixture: &Fixture) -> BTreeMap<String, u64> {
    let objects = fixture.backend.inner.list("").await.unwrap();
    objects
        .into_iter()
        .filter(|object| object.path.contains("/packs/"))
        .map(|object| (object.path, object.size))
        .collect()
}

fn reset(fixture: &Fixture) {
    fixture.backend.counts.reset();
    fixture.backend.ranges.lock().unwrap().clear();
}

/// The first create of a restarted server, and the next ones of the same server.
/// HEAD holds no pages at the start, so that every old page is in an object.
async fn restart(
    fixture: &Fixture,
    case: &str,
    names: Names,
    first: usize,
    output: &mut Vec<String>,
) {
    fixture.authority.pack_with_checkpoint().await.unwrap();
    let server = Authority::new_framed(fixture.storage.clone());
    for (number, label) in [(0, "cold"), (1, "second"), (2, "third")] {
        reset(fixture);
        let mut txn = server.begin_points().await.unwrap();
        let at = first + number;
        let staged = fixture.stage(&mut txn, at..at + 1, names, false).await;
        let outcome = match staged {
            Ok(()) => {
                let (result, _) = txn.publish_tracked_at(NOW).await;
                result.map_or_else(|error| error.to_string(), |_| "published".into())
            }
            Err(error) => format!("refused: {error}"),
        };
        let mut requests = Requests::default();
        requests.add(&fixture.backend).await;
        output.push(format!(
            "restart {case} {label} {outcome} {}",
            requests.per_create(1)
        ));
    }
}

#[tokio::test]
#[ignore = "run in the indexed commit size job"]
async fn sustained_creates_with_maintenance() {
    let started = Instant::now();
    let mut output = Vec::new();
    for count in [1_000, 100_000] {
        for group in [1] {
            let fixture = Fixture::new().await;
            fixture.packed(fixture.rows(count, true), ORGANIC).await;
            let case = format!("{count}/history/organic/spread/group-{group}");
            let names = Names::Spread(count);
            let loaded = format!("{case}/loaded");
            restart(&fixture, &loaded, names, 900_000, &mut output).await;
            sustain(&fixture, &case, names, 96, group, &mut output).await;
            restart(&fixture, &case, names, 910_000, &mut output).await;
        }
    }
    println!(
        "\nper create, as the backend saw it (refusals included)\n{}\nmeasured in {:.2}s",
        output.join("\n"),
        started.elapsed().as_secs_f64(),
    );
}

#[tokio::test]
#[ignore = "run in the indexed protocol job"]
async fn indexed_commit_size_matrix() {
    let started = Instant::now();
    let mut output = Vec::new();
    for count in [100, 1_000, 100_000] {
        for history in [false, true] {
            let fixture = Fixture::new().await;
            let rows = fixture.rows(count, history);
            let organic = (count > 100 && history).then(|| rows.clone());
            let kind = if history { "history" } else { "empty" };
            let packed = fixture.packed(rows, FULL).await;
            measure_case(
                &fixture,
                &packed,
                &format!("{count}/{kind}/full/adjacent"),
                Names::Adjacent,
                &mut output,
            )
            .await;
            if count > 100 {
                measure_case(
                    &fixture,
                    &packed,
                    &format!("{count}/{kind}/full/scattered"),
                    Names::Scattered(count),
                    &mut output,
                )
                .await;
            }
            if let Some(rows) = organic {
                drop(fixture);
                let fixture = Fixture::new().await;
                let packed = fixture.packed(rows, ORGANIC).await;
                for (label, names) in [
                    ("adjacent", Names::Adjacent),
                    ("scattered", Names::Scattered(count)),
                ] {
                    measure_case(
                        &fixture,
                        &packed,
                        &format!("{count}/{kind}/organic/{label}"),
                        names,
                        &mut output,
                    )
                    .await;
                }
            }
        }
    }
    let fixture = Fixture::new().await;
    let packed = fixture.packed(fixture.rows(1_000, true), FULL).await;
    let mut txn = fixture.authority.begin_points().await.unwrap();
    fixture
        .stage(&mut txn, 0..1, Names::Limits, false)
        .await
        .unwrap();
    let sent = publish(txn).await.unwrap();
    output.push(sample(
        "1000/history-limits",
        "single-1",
        1,
        &packed,
        &fixture.head().await,
        sent,
    ));
    println!(
        "\nmeasured in memory (bytes)\ncase action cmds HEAD canonical inline new catalog receipt intent branch mixed HEAD/cmd growth/cmd new/cmd\ncapacity rows: case canonical-window computed-stored-window canonical-group computed-stored-group\n{}\nmeasured in {:.2}s",
        output.join("\n"),
        started.elapsed().as_secs_f64(),
    );
}

#[tokio::test]
#[ignore = "run in the indexed protocol job"]
async fn one_schema_commit_can_exceed_canonical_head_limit() {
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
    // Engine-legal rows that catalog commands cannot create.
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
    let packed = fixture.packed(rows, FULL).await;
    let mut txn = fixture.authority.begin_points().await.unwrap();
    fixture
        .stage(&mut txn, 0..1, Names::Limits, false)
        .await
        .unwrap();
    let (sizes, _) = txn.preview_framed_fixture(NOW).unwrap();
    let result = publish(txn).await;
    assert_eq!(fixture.head().await, packed);
    let refusal = result.unwrap_err();
    assert!(refusal.starts_with("HEAD byte limit"), "{refusal}");
    assert!(sizes.json_bytes > HEAD_LIMIT);
    println!(
        "isolated single at empty HEAD, packed_head={}, canonical={}, framed={}, computed-stored-fit={}, refused={refusal}",
        packed.len(),
        sizes.json_bytes,
        sizes.framed_bytes,
        stored_fits(&sizes)
    );
}
