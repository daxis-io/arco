use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arco_catalog::{
    ArcoStateAdmin, ArcoStateReader, CatalogProjectionNotifier, ControlCatalogAuthority,
    ControlMvpPaths, ControlMvpStateStore, ProjectionIntentV1, ScanRequest, StateScope, StateToken,
};
use arco_core::storage::{ListPage, ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, MemoryBackend, ScopedStorage};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use uuid::Uuid;

pub const HEAD: &str = "control/v1/domains/catalog/head/current.json";
const PILOT: &str = "control/v1/domains/catalog/synthetic-attachment";
pub const STOCK_FORMAT: u32 = 9;
pub const ATTACHED_FORMAT: u32 = 10;
const TENANT: &str = "synthetic-tenant";
const MAX_FIXTURE_RECORD: usize = 16 * 1024;

pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn scope(storage: &ScopedStorage) -> StateScope {
    StateScope::new(storage.tenant_id(), storage.workspace_id(), "catalog")
}

pub fn store(storage: ScopedStorage) -> ControlMvpStateStore {
    let scope = scope(&storage);
    ControlMvpStateStore::new(storage, scope).unwrap()
}

struct PauseProjection;

impl CatalogProjectionNotifier for PauseProjection {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

pub fn catalog(storage: ScopedStorage) -> ControlCatalogAuthority {
    let scope = scope(&storage);
    ControlCatalogAuthority::new(storage, scope)
        .unwrap()
        .with_projection_notifier(Arc::new(PauseProjection))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pin {
    pub version: String,
    pub bytes: Bytes,
}

#[derive(Debug, Deserialize)]
struct StockHead {
    format_version: u32,
    scope: StateScope,
    manifest_id: String,
    manifest_checksum_sha256: String,
    logical_sequence: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachedHead {
    format_version: u32,
    scope: StateScope,
    epoch: u64,
    pub nonce: Uuid,
    base_version: String,
    base: Vec<u8>,
}

impl AttachedHead {
    fn attempt_key(&self) -> String {
        format!("{PILOT}/attempts/{}.json", self.nonce)
    }

    fn slot_key(&self) -> String {
        format!(
            "{PILOT}/wal/{}-{}/00000000000000000001",
            self.epoch, self.nonce
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Selection {
    pub head: AttachedHead,
}

impl Selection {
    pub async fn select(&self, storage: &ScopedStorage) -> WriteResult {
        let bytes = encode(&self.head);
        assert_eq!(
            storage.get_raw(&self.head.attempt_key()).await.unwrap(),
            bytes
        );
        storage
            .put_raw(
                HEAD,
                bytes,
                WritePrecondition::MatchesVersion(self.head.base_version.clone()),
            )
            .await
            .unwrap()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Slot {
    scope: StateScope,
    epoch: u64,
    nonce: Uuid,
    index: u64,
    previous_sha256: String,
    candidate: Vec<u8>,
}

fn encode(value: &impl Serialize) -> Bytes {
    let bytes = serde_json::to_vec(value).unwrap();
    assert!(bytes.len() <= MAX_FIXTURE_RECORD);
    bytes.into()
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> T {
    assert!(bytes.len() <= MAX_FIXTURE_RECORD);
    serde_json::from_slice(bytes).unwrap()
}

#[derive(Default)]
pub struct Pause {
    armed: AtomicBool,
    pub initial_read: OnceLock<Bytes>,
    pending: OnceLock<Cas>,
    reached: Notify,
    release: Notify,
}

impl Pause {
    pub fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    pub async fn prepared(&self) -> &Cas {
        self.reached.notified().await;
        self.pending.get().unwrap()
    }

    pub fn resume(&self) {
        self.release.notify_one();
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Cas {
    pub key: String,
    pub format: u32,
    pub version: String,
    candidate_sha256: String,
    outcome: Option<String>,
}

#[derive(Default)]
pub struct Trace {
    pub cas: Mutex<Vec<Cas>>,
    puts: AtomicUsize,
}

impl Trace {
    pub fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }
}

pub struct Fixture {
    workspace: &'static str,
    inner: Arc<dyn StorageBackend>,
    pub key: String,
    pub trace: Arc<Trace>,
    pub raw: ScopedStorage,
    pub warm_writer: OnceLock<ControlCatalogAuthority>,
    append_admitted: AtomicBool,
}

impl Fixture {
    pub fn new(workspace: &'static str) -> Self {
        Self::with_backend(workspace, Arc::new(MemoryBackend::new()))
    }

    pub fn with_backend(workspace: &'static str, inner: Arc<dyn StorageBackend>) -> Self {
        let trace = Arc::new(Trace::default());
        let root = ScopedStorage::new(inner.clone(), TENANT, workspace).unwrap();
        assert_eq!(ControlMvpPaths::new("catalog").current_pointer(), HEAD);
        let key = format!("{}/{HEAD}", root.scope().prefix());
        let raw = ScopedStorage::new(
            Arc::new(Backend {
                inner: inner.clone(),
                trace: trace.clone(),
                key: key.clone(),
                view: View::Direct(None),
            }),
            TENANT,
            workspace,
        )
        .unwrap();
        Self {
            workspace,
            inner,
            key,
            trace,
            raw,
            warm_writer: OnceLock::new(),
            append_admitted: AtomicBool::new(false),
        }
    }

    pub fn storage(&self, backend: Backend) -> ScopedStorage {
        ScopedStorage::new(Arc::new(backend), TENANT, self.workspace).unwrap()
    }

    pub fn empty_memory(&self) -> Self {
        Self::new(self.workspace)
    }

    pub async fn install_genesis(&self, generated: &Self) {
        assert_eq!(self.key, generated.key);
        let prefix = format!("{}/", self.raw.scope().prefix());
        let mut objects = generated.inner.list(&prefix).await.unwrap();
        assert_eq!(objects.len(), 6);
        // Immutable dependencies must be visible before publishing their selector.
        objects.sort_by(|a, b| (a.path == self.key, &a.path).cmp(&(b.path == self.key, &b.path)));
        assert_eq!(objects.last().unwrap().path, self.key);
        for object in objects {
            let bytes = generated.inner.get(&object.path).await.unwrap();
            let key = object.path.strip_prefix(&prefix).unwrap();
            let WriteResult::Success { version } = self
                .raw
                .put_raw(key, bytes.clone(), WritePrecondition::DoesNotExist)
                .await
                .unwrap()
            else {
                panic!("fixture genesis key must be fresh");
            };
            assert_eq!(self.raw.get_raw(key).await.unwrap(), bytes);
            assert_eq!(
                self.raw.head_raw(key).await.unwrap().unwrap().version,
                version
            );
        }
    }

    pub async fn pin(&self) -> Pin {
        match self
            .inner
            .get_bounded_with_meta(&self.key, MAX_FIXTURE_RECORD)
            .await
        {
            Ok((bytes, meta)) => {
                assert_eq!(meta.size, bytes.len() as u64);
                return Pin {
                    version: meta.version,
                    bytes,
                };
            }
            Err(Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            }) => {}
            Err(error) => panic!("pin selector: {error}"),
        }
        // MemoryBackend versions are monotonic. The two metadata observations
        // bind the exact bytes on this backend, like the stock pin path.
        let before = self.inner.head(&self.key).await.unwrap().unwrap();
        let bytes = self.inner.get(&self.key).await.unwrap();
        let after = self.inner.head(&self.key).await.unwrap().unwrap();
        assert_eq!(before.version, after.version);
        assert_eq!(before.size, bytes.len() as u64);
        Pin {
            version: before.version,
            bytes,
        }
    }

    fn view(&self, pin: Pin, slot: Option<String>) -> ScopedStorage {
        self.storage(Backend {
            inner: self.inner.clone(),
            trace: self.trace.clone(),
            key: self.key.clone(),
            view: View::Pinned { pin, slot },
        })
    }

    pub async fn inspect(&self, pin: &Pin) -> StateToken {
        let stock: StockHead = decode(&pin.bytes);
        assert_eq!(stock.format_version, STOCK_FORMAT);
        assert_eq!(stock.scope, scope(&self.raw));
        let manifest = self
            .raw
            .get_raw(&ControlMvpPaths::new("catalog").manifest_object(&stock.manifest_id))
            .await
            .unwrap();
        assert_eq!(digest(&manifest), stock.manifest_checksum_sha256);
        let store = store(self.view(pin.clone(), None));
        let token = store.current_state_token().await.unwrap();
        assert_eq!(token.authority_manifest_id(), stock.manifest_id);
        assert_eq!(token.logical_sequence(), stock.logical_sequence);
        // Exercise persisted state and intents before minting an attempt.
        store.scan(ScanRequest::new([])).await.unwrap();
        store.projection_outbox_at(token.clone()).await.unwrap();
        token
    }

    pub async fn prepare(&self, approved: &Pin, cut: &StateToken) -> Option<Selection> {
        let current = self.pin().await;
        if &current != approved || &self.inspect(&current).await != cut {
            return None;
        }
        let head = AttachedHead {
            format_version: ATTACHED_FORMAT,
            scope: scope(&self.raw),
            epoch: 1,
            nonce: Uuid::new_v4(),
            base_version: current.version,
            base: current.bytes.to_vec(),
        };
        assert!(matches!(
            self.raw
                .put_raw(
                    &head.attempt_key(),
                    encode(&head),
                    WritePrecondition::DoesNotExist
                )
                .await
                .unwrap(),
            WriteResult::Success { .. }
        ));
        Some(Selection { head })
    }

    pub async fn confirm(&self, claim: &Selection) -> Option<Pin> {
        let selected = self.pin().await;
        if selected.bytes != encode(&claim.head) || claim.head.scope != scope(&self.raw) {
            return None;
        }
        Some(selected)
    }

    pub async fn append_storage(&self, claim: &Selection) -> Option<ScopedStorage> {
        let selected = self.confirm(claim).await?;
        let slot = claim.head.slot_key();
        if self.raw.head_raw(&slot).await.unwrap().is_some() {
            return None;
        }
        let base = Pin {
            version: selected.version,
            bytes: Bytes::copy_from_slice(&claim.head.base),
        };
        self.inspect(&base).await;
        // One fixture owner gets one submission, including if its outcome is unresolved.
        if self.append_admitted.swap(true, Ordering::SeqCst) {
            return None;
        }
        Some(self.view(base, Some(slot)))
    }

    pub async fn selected_reader(&self) -> ScopedStorage {
        let selected = self.pin().await;
        let head: AttachedHead = decode(&selected.bytes);
        assert_eq!(head.format_version, ATTACHED_FORMAT);
        assert_eq!(head.scope, scope(&self.raw));
        assert_eq!(head.epoch, 1);
        assert_eq!(
            self.raw.get_raw(&head.attempt_key()).await.unwrap(),
            selected.bytes
        );
        let base = Pin {
            version: selected.version,
            bytes: Bytes::from(head.base.clone()),
        };
        self.inspect(&base).await;
        let bytes = match self.raw.get_raw(&head.slot_key()).await {
            Ok(data) => {
                let slot: Slot = decode(&data);
                assert_eq!(
                    (slot.scope, slot.epoch, slot.nonce, slot.index),
                    (head.scope, head.epoch, head.nonce, 1)
                );
                assert_eq!(slot.previous_sha256, digest(&base.bytes));
                let prior: StockHead = decode(&base.bytes);
                let candidate: StockHead = decode(&slot.candidate);
                assert_eq!(candidate.logical_sequence, prior.logical_sequence + 1);
                let manifest: Value = serde_json::from_slice(
                    &self
                        .raw
                        .get_raw(
                            &ControlMvpPaths::new("catalog")
                                .manifest_object(&candidate.manifest_id),
                        )
                        .await
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(manifest["payload"]["base_manifest_id"], prior.manifest_id);
                assert_eq!(
                    manifest["payload"]["parent_manifest_sha256"],
                    prior.manifest_checksum_sha256
                );
                Bytes::from(slot.candidate)
            }
            Err(Error::NotFound(_)) => base.bytes,
            Err(error) => panic!("read selected slot: {error}"),
        };
        let current = Pin {
            version: base.version,
            bytes,
        };
        self.inspect(&current).await;
        self.view(current, None)
    }

    pub fn assert_cas(&self, expected: &[(u32, bool)]) {
        let attempts = self.trace.cas.lock().unwrap();
        assert_eq!(attempts.len(), expected.len());
        for (actual, &(format, accepted)) in attempts.iter().zip(expected) {
            assert_eq!(actual.key, self.key);
            assert_eq!(actual.format, format);
            assert_eq!(
                actual.outcome.as_deref().unwrap().starts_with("accepted"),
                accepted
            );
        }
    }
}

pub struct Backend {
    inner: Arc<dyn StorageBackend>,
    trace: Arc<Trace>,
    key: String,
    view: View,
}

enum View {
    Direct(Option<Arc<Pause>>),
    // The synthetic compatible reader supplies only a validated format-9
    // cut. Its owner view redirects the final PUT to a single immutable slot.
    Pinned { pin: Pin, slot: Option<String> },
}

impl Backend {
    fn observe_read(&self, path: &str, bytes: &Bytes) {
        if path == self.key
            && let View::Direct(Some(pause)) = &self.view
            && pause.armed.load(Ordering::SeqCst)
        {
            let _ = pause.initial_read.set(bytes.clone());
        }
    }

    pub fn direct(fixture: &Fixture, pause: Option<Arc<Pause>>) -> Self {
        Self {
            inner: fixture.inner.clone(),
            trace: fixture.trace.clone(),
            key: fixture.key.clone(),
            view: View::Direct(pause),
        }
    }
}

#[async_trait]
impl StorageBackend for Backend {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        if path == self.key && matches!(self.view, View::Pinned { .. }) {
            return Err(Error::UnsupportedOperation {
                operation: "get_bounded_with_meta",
            });
        }
        let (bytes, meta) = self.inner.get_bounded_with_meta(path, max).await?;
        self.observe_read(path, &bytes);
        Ok((bytes, meta))
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if path == self.key
            && let View::Pinned { pin, .. } = &self.view
        {
            return Ok(pin.bytes.clone());
        }
        self.inner.get(path).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        let mut meta = self.inner.head(path).await?;
        if path == self.key
            && let (View::Pinned { pin, .. }, Some(meta)) = (&self.view, &mut meta)
        {
            meta.version.clone_from(&pin.version);
            meta.size = pin.bytes.len() as u64;
        }
        Ok(meta)
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        if path == self.key && matches!(self.view, View::Pinned { .. }) {
            let bytes = self.get(path).await?;
            let start = usize::try_from(range.start).unwrap();
            let end = usize::try_from(range.end).unwrap().min(bytes.len());
            return bytes
                .get(start..end)
                .map(Bytes::copy_from_slice)
                .ok_or_else(|| Error::storage("invalid pinned HEAD range"));
        }
        let bytes = self.inner.get_range(path, range).await?;
        self.observe_read(path, &bytes);
        Ok(bytes)
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.trace.puts.fetch_add(1, Ordering::SeqCst);
        match &self.view {
            View::Pinned { slot: None, .. } => Err(Error::storage("read-only selected cut")),
            View::Pinned {
                pin,
                slot: Some(slot_path),
            } if path == self.key => {
                let WritePrecondition::MatchesVersion(version) = &condition else {
                    return Err(Error::storage("attached append requires a pinned base"));
                };
                assert_eq!(version, &pin.version);
                let selector = self.inner.head(path).await?.unwrap();
                let exact = self.inner.get(path).await?;
                let claim: AttachedHead = decode(&exact);
                let root = path.strip_suffix(HEAD).unwrap();
                if selector.version != pin.version
                    || *slot_path != claim.slot_key()
                    || claim.base.as_slice() != pin.bytes.as_ref()
                    || self
                        .inner
                        .get(&format!("{root}{}", claim.attempt_key()))
                        .await?
                        != exact
                {
                    return Err(Error::storage("selected claim changed"));
                }
                let slot = Slot {
                    scope: claim.scope,
                    epoch: claim.epoch,
                    nonce: claim.nonce,
                    index: 1,
                    previous_sha256: digest(&pin.bytes),
                    candidate: data.to_vec(),
                };
                self.inner
                    .put(
                        &format!("{root}{slot_path}"),
                        encode(&slot),
                        WritePrecondition::DoesNotExist,
                    )
                    .await
            }
            View::Pinned { slot: Some(_), .. }
                if !matches!(condition, WritePrecondition::DoesNotExist) =>
            {
                Err(Error::storage("attached candidates must be immutable"))
            }
            View::Direct(pause) if path == self.key => {
                let header: Value = decode(&data);
                let version = match &condition {
                    WritePrecondition::MatchesVersion(version) => version.clone(),
                    WritePrecondition::DoesNotExist => {
                        return self.inner.put(path, data, condition).await;
                    }
                    WritePrecondition::None => {
                        return Err(Error::storage("unconditional selector PUT"));
                    }
                };
                let mut cas = Cas {
                    key: path.to_owned(),
                    format: serde_json::from_value(header["format_version"].clone()).unwrap(),
                    version,
                    candidate_sha256: digest(&data),
                    outcome: None,
                };
                if let Some(pause) = pause
                    && pause.armed.swap(false, Ordering::SeqCst)
                {
                    pause.pending.set(cas.clone()).unwrap();
                    pause.reached.notify_one();
                    pause.release.notified().await;
                }
                let result = self.inner.put(path, data, condition).await?;
                cas.outcome = Some(match &result {
                    WriteResult::Success { version } => format!("accepted:{version}"),
                    WriteResult::PreconditionFailed { current_version } => {
                        format!("rejected:{current_version}")
                    }
                });
                self.trace.cas.lock().unwrap().push(cas);
                Ok(result)
            }
            _ => self.inner.put(path, data, condition).await,
        }
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn delete(&self, _: &str) -> arco_core::Result<()> {
        Err(Error::storage("deletion disabled for this fixture"))
    }

    async fn signed_url(&self, _: &str, _: Duration) -> arco_core::Result<String> {
        Err(Error::storage("signed URLs disabled for this fixture"))
    }
}
