//! Stored states of the truth table and a backend that records and disturbs requests.
//!
//! Tests of every collector use these, so that each row means the same everywhere.

use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use arco_core::storage::{ListPage, ObjectMeta, StorageBackend};
use arco_core::{WritePrecondition, WriteResult};
use async_trait::async_trait;
use bytes::Bytes;

use super::*;
use crate::managed_delta_holds::{ENROLLMENT_PATH, HOLD_SET_PATH};
use crate::managed_delta_snapshot::{
    R2DeletionBoundaryAttestation, R2ReaderHoldProfile, supports_local_reader_holds,
};
use crate::retention_coordination::RETENTION_MUTATION_EPOCH_PATH;

pub const ENDPOINT: &str = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com";
pub const BUCKET: &str = "test-bucket";

const ROOT: &str = "03-renewed.json";

/// The stored bytes of one workspace state. `None` means that the object is absent.
#[derive(Clone)]
pub struct State {
    /// Row of the truth table.
    pub(crate) row: u32,
    pub(crate) name: String,
    pub(crate) enrollment: Option<Vec<u8>>,
    pub(crate) epoch: Option<Vec<u8>>,
    pub(crate) root: Option<Vec<u8>>,
    /// Part of the loader's error. Empty for the two rows that do not block.
    pub(crate) refusal: &'static str,
}

impl State {
    fn new(
        row: u32,
        name: &str,
        [enrollment, epoch, root]: [Option<Vec<u8>>; 3],
        refusal: &'static str,
    ) -> Self {
        Self {
            row,
            name: format!("row {row}: {name}"),
            enrollment,
            epoch,
            root,
            refusal,
        }
    }

    pub(crate) fn enrollment(&self) -> Option<&[u8]> {
        self.enrollment.as_deref()
    }

    pub(crate) fn with_epoch(self, epoch: Vec<u8>) -> Self {
        Self {
            epoch: Some(epoch),
            ..self
        }
    }

    /// Writes the three records. Everything else in the workspace stays.
    pub(crate) async fn install(&self, storage: &ScopedStorage) {
        for (path, bytes) in [
            (ENROLLMENT_PATH, &self.enrollment),
            (RETENTION_MUTATION_EPOCH_PATH, &self.epoch),
            (HOLD_SET_PATH, &self.root),
        ] {
            match bytes {
                Some(bytes) => put(storage, path, bytes.clone()).await,
                None => storage.delete(path).await.unwrap(),
            }
        }
    }
}

pub async fn put(storage: &ScopedStorage, path: &str, bytes: impl Into<Bytes>) {
    storage
        .put_raw(path, bytes.into(), WritePrecondition::None)
        .await
        .unwrap();
}

/// A plain epoch of an older binary.
pub fn plain(number: u64, in_flight: bool) -> Vec<u8> {
    let name = if in_flight { "claimed" } else { "idle" };
    changed(&format!("epoch-v1-{name}.json"), |epoch| {
        epoch["epoch"] = json!(number);
    })
}

/// A valid plain epoch of exactly this many bytes. JSON allows the white space.
pub fn plain_of_size(number: u64, in_flight: bool, size: usize) -> Vec<u8> {
    let mut bytes = plain(number, in_flight);
    assert!(bytes.len() <= size);
    bytes.resize(size, b' ');
    bytes
}

/// An epoch whose witness names exactly these root bytes.
pub fn witnessed(number: u64, root: &[u8]) -> Vec<u8> {
    let root_value: Value = serde_json::from_slice(root).unwrap();
    changed("epoch-v4-idle.json", |epoch| {
        epoch["epoch"] = json!(number);
        for key in ["allocation_id", "generation", "publication_id"] {
            epoch["hold_set_witness"][key] = root_value[key].clone();
        }
        epoch["hold_set_witness"]["root_sha256"] = json!(sha256_hex(root));
    })
}

/// The enrolled state (row 8) with this root.
pub fn enrolled(root: Vec<u8>) -> State {
    State::new(
        8,
        "enrolled",
        [
            Some(vector("enrollment-memory.json")),
            Some(witnessed(10, &root)),
            Some(root),
        ],
        "",
    )
}

/// The enrolled state of a set in the widest scope, for the fake R2 authority.
pub fn widest_state(root: Vec<u8>) -> State {
    let enrollment = changed("enrollment-r2.json", |record| {
        record["tenant"] = json!("t".repeat(128));
        record["workspace"] = json!("w".repeat(128));
    });
    State {
        enrollment: Some(enrollment),
        ..enrolled(root)
    }
}

/// The enrolled state for the fake R2 authority of [`Probe`].
pub fn enrolled_r2(root: Vec<u8>) -> State {
    State {
        enrollment: Some(vector("enrollment-r2.json")),
        ..enrolled(root)
    }
}

pub fn never_enrolled() -> Vec<State> {
    [
        ("no epoch", None),
        ("idle epoch", Some(plain(7, false))),
        ("claimed epoch", Some(plain(7, true))),
        ("armed restore", Some(vector("epoch-v2-armed-restore.json"))),
    ]
    .map(|(name, epoch)| State::new(1, name, [None, epoch, None], ""))
    .into()
}

/// At least one state for each row that blocks.
#[allow(clippy::too_many_lines)] // One line for each stored state.
pub fn block_states() -> Vec<State> {
    let enrollment = || Some(vector("enrollment-memory.json"));
    let with_floor = |floor: u64| {
        Some(changed("enrollment-memory.json", |record| {
            record["epoch_floor"] = json!(floor);
        }))
    };
    let root = |name: &str| Some(vector(name));
    let witness = || Some(witnessed(10, &vector(ROOT)));
    let witness_with = |key: &str, value: Value| {
        Some(changed("epoch-v4-idle.json", |epoch| {
            epoch["hold_set_witness"][key] = value;
        }))
    };
    let armed = || Some(vector("epoch-v4-armed-hold.json"));
    let garbage = || Some(b"{}".to_vec());
    let padded = |name: &str| {
        let mut bytes = vector(name);
        bytes.push(b'\n');
        Some(bytes)
    };
    let foreign = || {
        Some(changed(ROOT, |set| {
            set["allocation_id"] = json!(Uuid::from_u128(7));
        }))
    };

    let orphan = "hold set exists without an enrollment";
    let lost = "enrollment is missing";
    let no_epoch = "epoch is missing";
    let incomplete = "enrollment is incomplete";
    let older = "older operation";
    let rewound = "epoch was rewound";
    let unresolved = "unresolved hold publication";
    let foreign_root = "neither outcome of the armed publication";
    let missing = "selected hold set is missing";
    let mismatch = "differs from the epoch witness";
    let foreign_epoch = "belongs to another enrollment";
    [
        (2, "no epoch", [None, None, root("01-genesis.json")], orphan),
        (
            2,
            "idle epoch",
            [None, Some(plain(7, false)), root(ROOT)],
            orphan,
        ),
        (
            2,
            "unreadable root",
            [None, Some(plain(7, false)), garbage()],
            orphan,
        ),
        (3, "root present", [None, witness(), root(ROOT)], lost),
        (3, "root absent", [None, witness(), None], lost),
        (3, "armed", [None, armed(), root(ROOT)], lost),
        (4, "root absent", [enrollment(), None, None], no_epoch),
        (
            4,
            "genesis",
            [enrollment(), None, root("01-genesis.json")],
            no_epoch,
        ),
        (
            4,
            "root present",
            [enrollment(), None, root(ROOT)],
            no_epoch,
        ),
        (
            5,
            "root absent",
            [enrollment(), Some(plain(7, false)), None],
            incomplete,
        ),
        (
            5,
            "genesis",
            [enrollment(), Some(plain(7, false)), root("01-genesis.json")],
            incomplete,
        ),
        (
            5,
            "at the floor",
            [with_floor(7), Some(plain(7, false)), None],
            incomplete,
        ),
        (
            6,
            "root absent",
            [enrollment(), Some(plain(7, true)), None],
            older,
        ),
        (
            6,
            "genesis",
            [enrollment(), Some(plain(7, true)), root("01-genesis.json")],
            older,
        ),
        (
            7,
            "later root",
            [enrollment(), Some(plain(7, false)), root(ROOT)],
            rewound,
        ),
        (
            7,
            "later root in flight",
            [enrollment(), Some(plain(7, true)), root(ROOT)],
            rewound,
        ),
        (
            7,
            "below the floor",
            [with_floor(8), Some(plain(7, false)), None],
            rewound,
        ),
        (
            9,
            "predecessor",
            [enrollment(), armed(), root(ROOT)],
            unresolved,
        ),
        (
            9,
            "candidate",
            [enrollment(), armed(), root("04-released.json")],
            unresolved,
        ),
        (
            9,
            "barrier",
            [enrollment(), armed(), root("07-barrier.json")],
            unresolved,
        ),
        (
            10,
            "other root",
            [enrollment(), armed(), root("02-two-owners.json")],
            foreign_root,
        ),
        (
            10,
            "root absent",
            [enrollment(), armed(), None],
            foreign_root,
        ),
        (11, "root absent", [enrollment(), witness(), None], missing),
        (
            12,
            "older root",
            [enrollment(), witness(), root("02-two-owners.json")],
            mismatch,
        ),
        (
            12,
            "newer root",
            [enrollment(), witness(), root("04-released.json")],
            mismatch,
        ),
        (
            12,
            "generation",
            [
                enrollment(),
                witness_with("generation", json!(4)),
                root(ROOT),
            ],
            mismatch,
        ),
        (
            12,
            "publication",
            [
                enrollment(),
                witness_with("publication_id", json!(ulid(9))),
                root(ROOT),
            ],
            mismatch,
        ),
        (
            13,
            "allocation",
            [
                enrollment(),
                witness_with("allocation_id", json!(Uuid::from_u128(7))),
                root(ROOT),
            ],
            foreign_epoch,
        ),
        (
            13,
            "at the floor",
            [with_floor(10), witness(), root(ROOT)],
            foreign_epoch,
        ),
        (
            13,
            "claimed at the floor",
            [
                with_floor(9),
                Some(changed("epoch-v4-claimed.json", |epoch| {
                    assert_eq!(epoch["state"], "IN_FLIGHT");
                    epoch["epoch"] = json!(10);
                })),
                root(ROOT),
            ],
            foreign_epoch,
        ),
        (
            13,
            "root absent",
            [with_floor(10), witness(), None],
            foreign_epoch,
        ),
        (
            14,
            "enrollment",
            [garbage(), witness(), root(ROOT)],
            "cannot be decoded",
        ),
        (
            14,
            "enrollment layout",
            [padded("enrollment-memory.json"), witness(), root(ROOT)],
            "not canonical",
        ),
        (
            14,
            "enrollment version",
            [
                Some(changed("enrollment-memory.json", |v| {
                    v["version"] = json!(2);
                })),
                witness(),
                root(ROOT),
            ],
            "unsupported hold enrollment",
        ),
        (
            14,
            "enrollment authority",
            [root("enrollment-r2.json"), witness(), root(ROOT)],
            "another storage authority",
        ),
        (
            14,
            "epoch",
            [enrollment(), garbage(), root(ROOT)],
            "deserialize retention",
        ),
        (
            14,
            "epoch without enrollment",
            [None, garbage(), None],
            "deserialize retention",
        ),
        (
            14,
            "epoch version",
            [
                enrollment(),
                Some(changed("epoch-v4-idle.json", |v| v["version"] = json!(3))),
                root(ROOT),
            ],
            "unsupported retention mutation epoch",
        ),
        (
            14,
            "root",
            [
                enrollment(),
                Some(changed("epoch-v4-idle.json", |epoch| {
                    epoch["hold_set_witness"]["root_sha256"] = json!(sha256_hex(b"{}"));
                })),
                garbage(),
            ],
            "cannot be decoded",
        ),
        (
            14,
            "foreign root",
            [
                enrollment(),
                Some(changed("epoch-v4-idle.json", |epoch| {
                    epoch["hold_set_witness"]["root_sha256"] =
                        json!(sha256_hex(&foreign().unwrap()));
                })),
                foreign(),
            ],
            "another allocation",
        ),
    ]
    .into_iter()
    .map(|(row, name, records, refusal)| State::new(row, name, records, refusal))
    .collect()
}

/// Objects that appear just before the next request with this name.
struct Arrival {
    after: usize,
    request: String,
    objects: Vec<(String, Vec<u8>)>,
}

/// Stores in memory as the fake R2 authority and records every request.
#[derive(Default)]
pub struct Probe {
    inner: MemoryBackend,
    requests: Mutex<Vec<String>>,
    arrival: Mutex<Option<Arrival>>,
    /// Paths whose stable reads fail three times, with the state of the current read.
    unstable: Mutex<Vec<(String, bool, usize)>>,
    /// The hold record that this identity may not read.
    denied: Mutex<Option<&'static str>>,
}

impl std::fmt::Debug for Probe {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Probe")
    }
}

impl Probe {
    pub(crate) fn workspace() -> (Arc<Self>, ScopedStorage) {
        let backend = Arc::new(Self::default());
        let storage = ScopedStorage::new(backend.clone(), "tenant", "workspace").unwrap();
        (backend, storage)
    }

    fn short(path: &str) -> String {
        for (suffix, name) in [
            (RETENTION_MUTATION_EPOCH_PATH, "epoch"),
            (ENROLLMENT_PATH, "enrollment"),
            (HOLD_SET_PATH, "root"),
        ] {
            if path.ends_with(suffix) {
                return name.into();
            }
        }
        path.into()
    }

    async fn note(&self, operation: &str, path: &str) {
        let request = format!("{operation} {}", Self::short(path));
        let arrival = self.arrival.lock().unwrap().take_if(|arrival| {
            arrival.request == request && {
                let due = arrival.after == 0;
                arrival.after = arrival.after.saturating_sub(1);
                due
            }
        });
        if let Some(arrival) = arrival {
            for (path, bytes) in arrival.objects {
                let path = format!("tenant=tenant/workspace=workspace/{path}");
                let none = WritePrecondition::None;
                self.inner.put(&path, bytes.into(), none).await.unwrap();
            }
        }
        self.requests.lock().unwrap().push(request);
    }

    pub(crate) fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.requests.lock().unwrap())
    }

    /// Writes `objects` just before the next `request`, such as `HEAD root`.
    pub(crate) fn arrive(&self, request: &str, objects: Vec<(&str, Vec<u8>)>) {
        self.arrive_after(0, request, objects);
    }

    /// Like [`Self::arrive`], but lets this many such requests pass first.
    pub(crate) fn arrive_after(&self, after: usize, request: &str, objects: Vec<(&str, Vec<u8>)>) {
        *self.arrival.lock().unwrap() = Some(Arrival {
            after,
            request: request.into(),
            objects: objects
                .into_iter()
                .map(|(path, bytes)| (path.to_owned(), bytes))
                .collect(),
        });
    }

    /// Makes every stable read of the three hold records need all four attempts.
    pub(crate) fn disturb_hold_reads(&self) {
        *self.unstable.lock().unwrap() = ["epoch", "enrollment", "root"]
            .map(|name| (name.to_owned(), false, 0))
            .into();
    }

    /// Denies every read of `epoch`, `enrollment` or `root`. `None` allows all again.
    pub(crate) fn deny(&self, name: Option<&'static str>) {
        *self.denied.lock().unwrap() = name;
    }

    fn readable(&self, path: &str) -> arco_core::Result<()> {
        if *self.denied.lock().unwrap() == Some(Self::short(path).as_str()) {
            return Err(arco_core::Error::storage_with_source(
                "access to the hold record is denied",
                std::io::Error::from(std::io::ErrorKind::PermissionDenied),
            ));
        }
        Ok(())
    }

    fn read_started(&self, path: &str) {
        let name = Self::short(path);
        for (target, started, _) in &mut *self.unstable.lock().unwrap() {
            if *target == name {
                *started = true;
            }
        }
    }

    /// Whether the HEAD that ends a read must show another version.
    fn must_disturb(&self, path: &str) -> bool {
        let name = Self::short(path);
        for (target, started, failures) in &mut *self.unstable.lock().unwrap() {
            if *target == name && std::mem::take(started) {
                *failures = (*failures + 1) % 4;
                return *failures != 0;
            }
        }
        false
    }
}

#[async_trait]
impl StorageBackend for Probe {
    fn matches_r2_authority(&self, endpoint: &str, bucket: &str) -> bool {
        endpoint == ENDPOINT && bucket == BUCKET
    }
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.note("GET", path).await;
        self.readable(path)?;
        self.inner.get(path).await
    }
    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.note("GET", path).await;
        self.readable(path)?;
        self.read_started(path);
        self.inner.get_range(path, range).await
    }
    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.note("PUT", path).await;
        self.inner.put(path, bytes, condition).await
    }
    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.note("DELETE", path).await;
        self.inner.delete(path).await
    }
    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.note("LIST", prefix).await;
        self.inner.list(prefix).await
    }
    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.note("LIST", prefix).await;
        self.inner.list_page(prefix, start_after, limit).await
    }
    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.note("HEAD", path).await;
        self.readable(path)?;
        let mut meta = self.inner.head(path).await?;
        if self.must_disturb(path)
            && let Some(meta) = &mut meta
        {
            meta.version.push_str("-changed");
        }
        Ok(meta)
    }
    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// The bytes of a root vector.
pub fn root_vector(name: &str) -> Vec<u8> {
    vector(name)
}

/// Writes a version of `table` with real bytes, which a legacy pin checks.
pub async fn store_version(storage: &ScopedStorage, table: u128, files: usize) -> DescriptorEntry {
    let logs = std::iter::once("_delta_log/00000000000000000000.json".to_owned());
    let paths = logs.chain((0..files).map(|file| format!("part-{file:03}.parquet")));
    store_files(storage, table, 0, paths.collect()).await
}

/// Like [`store_version`], at the largest real shape of section 6: 16 logs and 32 files with
/// names of 128 characters.
pub async fn store_widest_version(storage: &ScopedStorage, table: u128) -> DescriptorEntry {
    let logs = (0..16).map(|log| format!("_delta_log/{log:020}.json"));
    let files = (0..32).map(|file| format!("{file:03}{}.parquet", "p".repeat(117)));
    store_files(storage, table, 15, logs.chain(files).collect()).await
}

async fn store_files(
    storage: &ScopedStorage,
    table: u128,
    version: i64,
    paths: Vec<String>,
) -> DescriptorEntry {
    let table = Uuid::from_u128(table);
    let mut objects = Vec::new();
    for path in paths {
        let object = object(&path, path.len() as u64);
        let root = arco_core::DeltaPaths::legacy(table).table_root().to_owned();
        put(storage, &format!("{root}/{path}"), path.into_bytes()).await;
        objects.push(object);
    }
    describe(storage, table, version, objects)
}

/// A root with one named hold for each version.
pub fn set_with(storage: &ScopedStorage, versions: &[&DescriptorEntry]) -> Vec<u8> {
    let mut draft = Draft::new(&stored("01-genesis.json"), 60_000, 70, 71);
    for (number, entry) in versions.iter().enumerate() {
        let (id, name) = (hold_id(100 + number as u128), format!("hold:{number}"));
        draft.acquire(&id, named_owner(), &name, 3_600_000, entry);
    }
    let set = draft.finish().unwrap();
    set.encode(&enrollment(), storage).unwrap()
}

/// Every log and data file of one version.
pub fn source_paths(storage: &ScopedStorage, entry: &DescriptorEntry) -> BTreeSet<String> {
    let reference = entry.descriptor.reference(storage, entry.sha256.clone());
    let paths = entry.descriptor.source_paths(&reference.unwrap());
    paths.unwrap().into_iter().collect()
}

/// Retains the version with a `pin_` hold of the released format.
pub async fn legacy_pin(storage: &ScopedStorage, entry: &DescriptorEntry) -> String {
    let descriptor = &entry.descriptor;
    let attestation = R2DeletionBoundaryAttestation {
        private_isolated_bucket: true,
        evidence_ref: "test".into(),
    };
    let profile = (!supports_local_reader_holds(storage)).then(|| {
        R2ReaderHoldProfile::from_operator_attestation(
            storage.backend().clone(),
            ENDPOINT,
            BUCKET,
            storage.tenant_id(),
            storage.workspace_id(),
            &attestation,
        )
        .unwrap()
    });
    crate::managed_delta_snapshot::retain_verified_snapshot(
        storage,
        &Ulid::new().to_string(),
        descriptor.catalog_id,
        descriptor.input_identity.clone(),
        descriptor.objects.clone(),
        profile.as_ref(),
    )
    .await
    .unwrap()
    .1
}

/// The longest legal tenant and workspace names.
pub fn widest_scope(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
    limits::wide_scope(backend)
}

/// A root with 512 files and every limit of section 6 in use.
pub fn widest_root() -> Vec<u8> {
    canonical(&limits::widest_set(64)).unwrap()
}
