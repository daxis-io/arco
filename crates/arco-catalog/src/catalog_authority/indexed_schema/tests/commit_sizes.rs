#![allow(clippy::print_stdout)]

use super::*;
use crate::catalog_authority::indexed_records::CatalogBody;
use crate::catalog_authority::{CatalogRecordV1, SchemaRecordV1, resolve_catalog};
use arco_core::storage::StorageBackend as _;
use arco_indexed_state::{FIXTURE_ALLOCATION, HEAD};
use serde::Deserialize;

const NOW: i64 = 1_700_000_000_000;
const HEAD_LIMIT: usize = 256 * 1024;
const KEY_LIMIT: usize = 640;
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
                match number / 9 {
                    0 => format!("existing_{slot:06}a"),
                    lap => format!("existing_{slot:06}a{lap}"),
                }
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
}

impl Fixture {
    fn new() -> Self {
        let backend = Arc::new(Backend::default());
        let storage = ScopedStorage::new_metastore_scoped(backend.clone(), &scope()).unwrap();
        Self {
            backend,
            authority: Authority::new(storage.clone(), FIXTURE_ALLOCATION),
            storage,
        }
    }

    async fn packed(&self, rows: FixtureRows, fill: usize) -> Bytes {
        self.authority
            .initialize_history_fixture(rows, fill)
            .await
            .unwrap();
        self.authority.pack().await.unwrap();
        let head = self.head().await;
        assert!(
            self.authority
                .inline_pages_fixture(&head)
                .unwrap()
                .is_empty()
        );
        head
    }

    async fn head(&self) -> Bytes {
        self.storage.get_raw(HEAD).await.unwrap()
    }

    /// Puts an older HEAD back. Only a new server accepts that.
    async fn restored(&self, head: &Bytes) -> Self {
        self.storage
            .put_raw(HEAD, head.clone(), WritePrecondition::None)
            .await
            .unwrap();
        Self {
            backend: self.backend.clone(),
            storage: self.storage.clone(),
            authority: Authority::new(self.storage.clone(), FIXTURE_ALLOCATION),
        }
    }

    /// The rows of `count` schemas with their guards, and with the receipt and
    /// audit row of each create for `history`.
    fn rows(&self, count: usize, history: bool) -> FixtureRows {
        let mut rows: FixtureRows = indexed_rows(count)
            .into_iter()
            .map(|(name, bytes)| (name, (bytes, None)))
            .collect();
        if history {
            let created = schema_fixture_rows(count).unwrap();
            let created = created
                .iter()
                .filter(|(raw, _)| raw.first() == Some(&OBJECT_KEY_TAG));
            for (sequence, (raw, bytes)) in (1..).zip(created) {
                // Clients draw a key when they send a request, so receipts are
                // in the order of their creates, before those of the test.
                let key = key_at(NOW - 1_000_000 + sequence);
                let (request, answer, target, privilege) = if raw.get(1) == Some(&CATALOG_KIND) {
                    let catalog: CatalogRecordV1 = serde_json::from_slice(bytes).unwrap();
                    let input = serde_json::json!({"name": catalog.name});
                    (
                        self.request("create_catalog", &input, key),
                        Answer::catalog(&CatalogBody::new(catalog.into()).unwrap()),
                        "METASTORE:indexed-catalog",
                        "CREATE_CATALOG",
                    )
                } else {
                    let schema: SchemaRecordV1 = serde_json::from_slice(bytes).unwrap();
                    let command = NewSchema {
                        id: schema.id.clone(),
                        catalog: "parent",
                        description: None,
                        name: &schema.name,
                    };
                    (
                        self.request("create_schema", &command, key),
                        Answer::schema(&SchemaBody::new("parent", schema.clone().into()).unwrap()),
                        "CATALOG:parent-id",
                        "CREATE_SCHEMA",
                    )
                };
                // Bulk loading makes few revisions. The old audit rows are after
                // the new ones here, which has the same shape as before them.
                let source = Source {
                    commit_id: format!("{sequence:064x}"),
                    revision: 1_000_000_000 + sequence.unsigned_abs(),
                    command: 0,
                    restore_generation: 0,
                };
                let (key, receipt, expiry) = request
                    .receipt_row(&source, target, &answer.unwrap())
                    .unwrap()
                    .unwrap();
                rows.insert(key, (receipt.to_vec(), Some(expiry)));
                let (key, audit) = request
                    .audit_row(&source, &allow(target, privilege))
                    .unwrap();
                rows.insert(key, (audit.to_vec(), None));
            }
        }
        assert_eq!(rows.len(), (count + 1) * if history { 5 } else { 3 });
        rows
    }

    fn request(&self, family: &'static str, input: &impl Serialize, key: Uuid) -> Request {
        let key = key.to_string();
        let mut request =
            Request::freeze(&self.authority, family, input, &caller("alice"), Some(&key)).unwrap();
        request.record_id = "00000000-0000-7000-8000-000000000000".into();
        request.occurred_at_ms = NOW;
        request
    }

    /// Stages up to `count` creates, each as one command of the open revision, and
    /// returns how many fit.
    async fn stage(&self, txn: &mut PointTxn, first: usize, count: usize, names: Names) -> usize {
        for number in first..first + count {
            if number > first {
                match txn.next_command() {
                    Ok(_) => {}
                    Err(Error::NextRevision) => return number - first,
                    Err(error) => panic!("unexpected engine failure: {error}"),
                }
            }
            let id = format!("00000000-0000-7000-8000-{number:012x}");
            let name = names.name(number);
            let limits = matches!(names, Names::Limits);
            validate_name(&name, "schema").unwrap();
            let key = key_at(NOW + i64::try_from(number).unwrap());
            let target = "CATALOG:parent-id";
            let description = if limits {
                // Without its own description, how much room does a receipt leave?
                let body = SchemaBody {
                    id: id.clone(),
                    catalog: "parent".into(),
                    name: name.clone(),
                    description: Some(String::new()),
                    created_at: "2023-11-14T22:13:20+00:00".into(),
                    updated_at: "2023-11-14T22:13:20+00:00".into(),
                };
                let (_, receipt, _) = self
                    .request("create_schema", &(), key)
                    .receipt_row(&Source::open(txn), target, &Answer::schema(&body).unwrap())
                    .unwrap()
                    .unwrap();
                Some("x".repeat(VALUE_LIMIT - receipt.len()))
            } else {
                None
            };
            let command = NewSchema {
                id,
                catalog: "parent",
                description: description.as_deref(),
                name: &name,
            };
            let request = self.request("create_schema", &command, key);
            // The reads of an admission, then the writes of the command.
            assert!(request.original(txn).await.unwrap().is_none());
            let parent = find_catalog(txn, "parent").await.unwrap().unwrap();
            let owner = current_owner(txn, CATALOG_KIND, &parent).await.unwrap();
            assert!(owner.is_some());
            let source = Source::open(txn);
            let allow = allow(target, "CREATE_SCHEMA");
            let answer = stage(txn, &request, &command, &parent, &allow)
                .await
                .unwrap();
            if limits {
                let row = request.receipt_row(&source, target, &answer).unwrap();
                assert_eq!(row.unwrap().1.len(), VALUE_LIMIT);
            }
        }
        count
    }
}

/// A `UUIDv7` of that time. No two calls of one test use the same time.
fn key_at(ms: i64) -> Uuid {
    let mut hasher = std::hash::DefaultHasher::new();
    ms.hash(&mut hasher);
    let mut random = [0; 10];
    for (place, byte) in random.iter_mut().zip(hasher.finish().to_be_bytes()) {
        *place = byte;
    }
    uuid::Builder::from_unix_timestamp_millis(ms.unsigned_abs(), &random).into_uuid()
}

async fn publish(txn: PointTxn) -> Work {
    let (result, work) = txn.publish_tracked_at(NOW).await;
    result.unwrap();
    assert!((1..=2).contains(&work.put_attempts));
    work
}

#[derive(Deserialize)]
enum MeasuredPage {
    #[serde(rename = "leaf.v1")]
    Leaf(Vec<(String, serde::de::IgnoredAny)>),
    #[serde(rename = "branch.v1")]
    Branch(Vec<Child>),
}

#[derive(Deserialize)]
struct Child {
    first: String,
}

/// New page bytes of one commit, by tree and then by what a page holds.
#[derive(Default)]
struct Split {
    catalog_leaves: usize,
    catalog_branches: usize,
    guards: usize,
    receipts: usize,
    audit: usize,
    /// Leaves of the records tree that hold two families.
    mixed: usize,
    records_branches: usize,
}

impl Split {
    fn add(&mut self, page: &[u8]) {
        let family = |key: &str| key.split('/').next().unwrap().to_owned();
        let place = match serde_json::from_slice(page).unwrap() {
            MeasuredPage::Branch(children) => match family(&children.first().unwrap().first) {
                tree if tree == "kv" => &mut self.catalog_branches,
                _ => &mut self.records_branches,
            },
            MeasuredPage::Leaf(rows) => {
                let families: std::collections::BTreeSet<_> =
                    rows.iter().map(|(key, _)| family(key)).collect();
                match families.first().unwrap().as_str() {
                    _ if families.len() > 1 => &mut self.mixed,
                    "kv" => &mut self.catalog_leaves,
                    "guard" => &mut self.guards,
                    "receipt" => &mut self.receipts,
                    "audit" => &mut self.audit,
                    other => panic!("unexpected family {other}"),
                }
            }
        };
        *place += page.len();
    }

    fn catalog(&self) -> usize {
        self.catalog_leaves + self.catalog_branches
    }

    fn records(&self) -> usize {
        self.guards + self.receipts + self.audit + self.mixed + self.records_branches
    }
}

/// Prints at once, so that a job that is stopped still shows what it measured.
fn report(line: &str) {
    println!("{line}");
}

fn sample(
    fixture: &Fixture,
    case: &str,
    action: &str,
    commands: usize,
    before: &Bytes,
    after: &Bytes,
    sent: usize,
) -> String {
    let old = fixture.authority.inline_pages_fixture(before).unwrap();
    let pages = fixture.authority.inline_pages_fixture(after).unwrap();
    let inline: usize = pages.values().map(Bytes::len).sum();
    assert_eq!(after.len(), sent);
    assert!(inline < sent && sent <= HEAD_LIMIT);
    assert!(old.keys().all(|digest| pages.contains_key(digest)));
    let mut split = Split::default();
    for (digest, bytes) in &pages {
        if !old.contains_key(digest) {
            split.add(bytes);
        }
    }
    let (catalog, records) = (split.catalog(), split.records());
    let new = catalog + records;
    assert!(catalog > 0 && records > 0);
    assert_eq!(new + old.values().map(Bytes::len).sum::<usize>(), inline);
    let Split {
        catalog_leaves,
        catalog_branches,
        guards,
        receipts,
        audit,
        mixed,
        records_branches,
    } = split;
    let per_command = |bytes| {
        f64::from(u32::try_from(bytes).unwrap()) / f64::from(u32::try_from(commands).unwrap())
    };
    format!(
        "{case} {action} {commands} {sent} {inline} {new} | {catalog} {catalog_leaves} {catalog_branches} | {records} {guards} {receipts} {audit} {mixed} {records_branches} | {:.1} {:.1} {:.1}",
        per_command(sent),
        per_command(sent - before.len()),
        per_command(new),
    )
}

/// Publishes single creates until one also packs, and returns the creates per pack.
async fn measure_window(fixture: &Fixture, packed: &Bytes, case: &str, names: Names) -> usize {
    let mut before = packed.clone();
    for number in 0..=8 {
        let mut txn = fixture.authority.begin_points().await.unwrap();
        assert_eq!(fixture.stage(&mut txn, number, 1, names).await, 1);
        let work = publish(txn).await;
        let after = fixture.head().await;
        if work.put_attempts == 2 {
            report(&format!(
                "{case} single-{} packs uploaded={} HEAD={}",
                number + 1,
                work.put_bytes,
                after.len()
            ));
            return number + 1;
        }
        let sent = usize::try_from(work.put_bytes).unwrap();
        report(&sample(
            fixture,
            case,
            &format!("single-{}", number + 1),
            1,
            &before,
            &after,
            sent,
        ));
        before = after;
    }
    panic!("HEAD holds at most eight recent roots");
}

/// Publishes one revision of so many creates. Returns whether it needed one PUT.
async fn group_fits(
    fixture: &Fixture,
    packed: &Bytes,
    case: &str,
    names: Names,
    commands: usize,
) -> bool {
    let fixture = &fixture.restored(packed).await;
    let mut txn = fixture.authority.begin_points().await.unwrap();
    if fixture.stage(&mut txn, 0, commands, names).await < commands {
        return false;
    }
    let work = publish(txn).await;
    let after = fixture.head().await;
    if work.put_attempts == 2 {
        report(&format!(
            "{case} group {commands} packs uploaded={} HEAD={}",
            work.put_bytes,
            after.len()
        ));
        return false;
    }
    let sent = usize::try_from(work.put_bytes).unwrap();
    report(&sample(
        fixture, case, "group", commands, packed, &after, sent,
    ));
    true
}

/// Publishes revisions of several creates, and returns the most that need one
/// PUT and the most that one revision admits.
async fn measure_groups(
    fixture: &Fixture,
    packed: &Bytes,
    case: &str,
    names: Names,
) -> (usize, usize) {
    // Staging every size would cost the square of the largest one.
    let (mut one_put, mut too_many) = (0, 65);
    for commands in [1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64] {
        if !group_fits(fixture, packed, case, names, commands).await {
            too_many = commands;
            break;
        }
        one_put = commands;
    }
    while too_many - one_put > 1 {
        let commands = usize::midpoint(one_put, too_many);
        if group_fits(fixture, packed, case, names, commands).await {
            one_put = commands;
        } else {
            too_many = commands;
        }
    }
    let fixture = &fixture.restored(packed).await;
    let mut txn = fixture.authority.begin_points().await.unwrap();
    let staged = fixture.stage(&mut txn, 0, 64, names).await;
    let work = publish(txn).await;
    report(&format!(
        "{case} group {staged} is the most, uploaded={}",
        work.put_bytes
    ));
    (one_put, staged)
}

async fn measure_case(fixture: &Fixture, packed: &Bytes, case: &str, names: Names) {
    let started = Instant::now();
    let fixture = &fixture.restored(packed).await;
    let window = measure_window(fixture, packed, case, names).await;
    let (one_put, group) = Box::pin(measure_groups(fixture, packed, case, names)).await;
    report(&format!("capacity {case} {window} {one_put} {group}"));
    let seconds = started.elapsed().as_secs_f64();
    println!("{case} took {seconds:.2}s");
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
async fn sustain(fixture: &Fixture, case: &str, names: Names, creates: usize, group: usize) {
    let old = pack_sizes(fixture).await;
    let mut create = Requests::default();
    let mut maintenance = Requests::default();
    let mut runs = 0;
    let mut revisions = 0;
    let mut done = 0;
    while done < creates {
        reset(fixture);
        let mut txn = fixture.authority.begin_points().await.unwrap();
        let staged = fixture.stage(&mut txn, done, group, names).await;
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
    let size = |at: usize| sizes.get(at).copied().unwrap();
    let packs = sizes.len();
    assert!(packs > 16, "{case}: only {packs} packs");
    assert!(!create.ranges.contains_key("repeated"), "{case}");
    let count = |value| f64::from(u32::try_from(value).unwrap());
    report(&format!(
        "sustained {case} creates={done} revisions={revisions} packs={packs} maintenance={runs} creates/pack={:.2} | create {} | maintenance {}",
        count(done) / count(packs),
        create.per_create(done),
        maintenance.per_create(done),
    ));
    report(&format!(
        "pack bytes {case} smallest={} median={} largest={}",
        size(0),
        size(packs / 2),
        size(packs - 1)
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
async fn restart(fixture: &Fixture, case: &str, names: Names, first: usize) {
    fixture.authority.pack_with_checkpoint().await.unwrap();
    let server = Authority::new(fixture.storage.clone(), FIXTURE_ALLOCATION);
    for (number, label) in [(0, "cold"), (1, "second"), (2, "third")] {
        reset(fixture);
        let mut txn = server.begin_points().await.unwrap();
        assert_eq!(fixture.stage(&mut txn, first + number, 1, names).await, 1);
        let (result, _) = txn.publish_tracked_at(NOW).await;
        let mut requests = Requests::default();
        requests.add(&fixture.backend).await;
        result.unwrap();
        report(&format!(
            "restart {case} {label} published {}",
            requests.per_create(1)
        ));
    }
    // Each on a new server: a get of the parent, a get of an absent name, which must
    // look the same to a caller who may not see the parent, and a replay of the
    // first create.
    fixture.authority.pack_with_checkpoint().await.unwrap();
    for label in ["get", "absent", "replay"] {
        let server = Authority::new(fixture.storage.clone(), FIXTURE_ALLOCATION);
        reset(fixture);
        let mut txn = server.begin_points().await.unwrap();
        if label == "get" {
            resolve_catalog(&mut txn, "parent").await.unwrap();
        } else if label == "absent" {
            assert!(find_catalog(&mut txn, "parens").await.unwrap().is_none());
        } else {
            let name = names.name(first);
            let command = NewSchema {
                id: String::new(),
                catalog: "parent",
                description: None,
                name: &name,
            };
            let key = key_at(NOW + i64::try_from(first).unwrap());
            let request = fixture.request("create_schema", &command, key);
            let original = request.original(&mut txn).await.unwrap().unwrap();
            assert_eq!(original.replay_target(), Some("CATALOG:parent-id"));
        }
        if label != "absent" {
            let owner = current_owner(&mut txn, CATALOG_KIND, "parent-id").await;
            assert!(owner.unwrap().is_some());
        }
        let mut requests = Requests::default();
        requests.add(&fixture.backend).await;
        report(&format!(
            "restart {case} {label} {}",
            requests.per_create(1)
        ));
    }
}

#[tokio::test]
#[ignore = "run in the indexed commit size job"]
async fn sustained_creates_with_maintenance() {
    let started = Instant::now();
    println!("\nper create, as the backend saw it (refusals included)");
    for count in [1_000, 100_000] {
        for group in [1, 8] {
            let fixture = Fixture::new();
            fixture.packed(fixture.rows(count, true), ORGANIC).await;
            println!("loaded after {:.2}s", started.elapsed().as_secs_f64());
            let case = format!("{count}/history/organic/spread/group-{group}");
            let names = Names::Spread(count);
            let loaded = format!("{case}/loaded");
            restart(&fixture, &loaded, names, 900_000).await;
            sustain(&fixture, &case, names, 96 * group, group).await;
            restart(&fixture, &case, names, 910_000).await;
        }
    }
    println!("measured in {:.2}s", started.elapsed().as_secs_f64());
}

#[tokio::test]
#[ignore = "run in the indexed commit size job"]
async fn indexed_commit_size_matrix() {
    let started = Instant::now();
    println!(
        "\nmeasured in memory (bytes)\ncase action cmds HEAD inline new | catalog-tree leaves branches | records-tree guards receipts audit mixed branches | HEAD/cmd growth/cmd new/cmd\ncapacity rows: case creates-per-pack creates-in-one-PUT creates-in-one-revision"
    );
    for count in [100, 1_000, 100_000] {
        for history in [false, true] {
            let fixture = Fixture::new();
            let rows = fixture.rows(count, history);
            let organic = (count > 100 && history).then(|| rows.clone());
            let kind = if history { "history" } else { "empty" };
            println!("made rows after {:.2}s", started.elapsed().as_secs_f64());
            let packed = fixture.packed(rows, FULL).await;
            println!("loaded after {:.2}s", started.elapsed().as_secs_f64());
            Box::pin(measure_case(
                &fixture,
                &packed,
                &format!("{count}/{kind}/full/adjacent"),
                Names::Adjacent,
            ))
            .await;
            if count > 100 {
                Box::pin(measure_case(
                    &fixture,
                    &packed,
                    &format!("{count}/{kind}/full/scattered"),
                    Names::Scattered(count),
                ))
                .await;
            }
            if let Some(rows) = organic {
                drop(fixture);
                let fixture = Fixture::new();
                let packed = fixture.packed(rows, ORGANIC).await;
                for (label, names) in [
                    ("adjacent", Names::Adjacent),
                    ("scattered", Names::Scattered(count)),
                ] {
                    Box::pin(measure_case(
                        &fixture,
                        &packed,
                        &format!("{count}/{kind}/organic/{label}"),
                        names,
                    ))
                    .await;
                }
            }
        }
    }
    let fixture = Fixture::new();
    let packed = fixture.packed(fixture.rows(1_000, true), FULL).await;
    let mut txn = fixture.authority.begin_points().await.unwrap();
    assert_eq!(fixture.stage(&mut txn, 0, 1, Names::Limits).await, 1);
    let work = publish(txn).await;
    assert_eq!(work.put_attempts, 1);
    report(&sample(
        &fixture,
        "1000/history-limits",
        "single-1",
        1,
        &packed,
        &fixture.head().await,
        usize::try_from(work.put_bytes).unwrap(),
    ));
    println!("measured in {:.2}s", started.elapsed().as_secs_f64());
}

#[tokio::test]
#[ignore = "run in the indexed commit size job"]
async fn a_largest_schema_commit_fits_on_an_empty_tail() {
    let fixture = Fixture::new();
    let id = "00000000-0000-7000-8000-000000000000";
    let name = format!("{}000000", "x".repeat(249));
    let mut rows = fixture.rows(0, false);
    let receipt = format!(
        "receipt/{}/{}",
        key_at(NOW).simple(),
        fixture
            .authority
            .record_digest(RecordDigest::Principal, b"alice")
    );
    // Fill five disjoint leaves with maximum-size physical keys and values.
    // Engine-legal rows that catalog commands cannot create.
    for (prefix, count) in [
        (key(&object_key(SCHEMA_KIND, id)), 15),
        (
            key(&name_index_key(SCHEMA_KIND, Some("parent-id"), &name)),
            15,
        ),
        (format!("guard/2/{id}"), 15),
        (receipt, 16),
        // The audit family is the first one, so any new row of it goes here.
        (format!("audit/{:020}/", u64::MAX), 16),
    ] {
        for i in 0..count {
            let neighbor = format!("{prefix}{i:02}{}", "x".repeat(KEY_LIMIT - prefix.len() - 2));
            rows.insert(neighbor, (vec![b'x'; VALUE_LIMIT], None));
        }
    }
    let packed = fixture.packed(rows, FULL).await;
    let mut txn = fixture.authority.begin_points().await.unwrap();
    assert_eq!(fixture.stage(&mut txn, 0, 1, Names::Limits).await, 1);
    let work = publish(txn).await;
    println!(
        "largest single create at an empty tail, packed_head={}, HEAD={}, PUTs={}, uploaded={}",
        packed.len(),
        fixture.head().await.len(),
        work.put_attempts,
        work.put_bytes,
    );
}
