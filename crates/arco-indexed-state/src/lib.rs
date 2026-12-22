//! Nonproduction indexed successor of the bounded journal experiment.
//!
//! A selected root authenticates ordered pages. Changed pages and the new root
//! publish together in HEAD; packing relocates pages without changing revisions.
//! This crate intentionally does not implement production authorization or GC.

mod byte_string;
mod capture;
mod checkpoint;
pub mod head_frame;
mod index;
pub mod journal_bytes;
mod points;
mod retention;
pub use capture::{CapturedRevision, DependencyInventory, ObservedRead};
pub use points::{PointTxn, Successor};
pub use retention::{FoldIntent, Protection, Refusal, RetentionPlan};

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arco_core::storage::ObjectMeta;
use arco_core::{AuthorityWritePrecondition, ScopedAuthorityStore, ScopedStorage, WriteResult};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use index::{Cell, MAX_NODE_BYTES, Node, Ref, WIDTH};

const FORMAT: &str = "arco-indexed-journal-probe-v3";
/// Scope-relative selection object for the experimental indexed authority.
pub const HEAD: &str = "experiments/indexed-journal-v3/head.json";
const MAX_HEAD_BYTES: usize = 256 * 1024;
const MAX_PACK_BYTES: usize = 4 * 1024 * 1024;
const MAX_PACK_INDEX_BYTES: usize = 128 * 1024;
const MAX_PACKS: usize = 4;
const MAX_RECENT: usize = 8;
const CACHE_BYTES: usize = 2 * 1024 * 1024;

/// An experimental protocol failure; no successful ACK is synthesized on failure.
#[derive(Debug)]
pub enum Error {
    /// Storage error, including unsupported native bounded reads.
    Storage(arco_core::Error),
    /// JSON decoding or encoding error.
    Json(serde_json::Error),
    /// Malformed or unauthenticated input.
    Invalid(&'static str),
    /// HEAD changed while a mutation or relocation was prepared.
    Conflict,
    /// A failed publication could not be proven committed.
    Ambiguous,
    /// A bounded resource needs maintenance or a smaller command.
    Backpressure(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "storage: {e}"),
            Self::Json(e) => write!(f, "encoding: {e}"),
            Self::Invalid(e) => write!(f, "invalid: {e}"),
            Self::Conflict => f.write_str("HEAD conflict"),
            Self::Ambiguous => f.write_str("unresolved publication"),
            Self::Backpressure(e) => write!(f, "backpressure: {e}"),
        }
    }
}
impl std::error::Error for Error {}
impl From<arco_core::Error> for Error {
    fn from(value: arco_core::Error) -> Self {
        Self::Storage(value)
    }
}
impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Self::Json(value)
    }
}
type Result<T> = std::result::Result<T, Error>;
fn logical_id(scope: &str, version: &str, revision: u64) -> Result<String> {
    Ok(index::commitment(
        scope,
        b"logical-commit",
        &encode(&(version, revision))?,
    ))
}
fn invalid(message: &'static str) -> Error {
    Error::Invalid(message)
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
}

/// Work actually performed by one operation; initialization is measured separately.
#[derive(Default, Clone, Debug, Serialize)]
pub struct Work {
    /// Coherent, native HEAD-object GETs (not metadata HEAD probes).
    pub head_reads: u64,
    /// Bounded immutable page/index range reads.
    pub range_reads: u64,
    /// Actual bytes returned by authority and immutable reads.
    pub bytes_read: u64,
    /// Attempted PUTs, including failed preconditions.
    pub put_attempts: u64,
    /// Body bytes submitted by logical PUT attempts; transport retries are traced separately.
    pub put_bytes: u64,
    /// Pages decoded and authenticated after a cache miss.
    pub nodes_authenticated: u64,
    /// Candidate pages hashed; includes superseded intermediate paths.
    pub nodes_hashed: u64,
    /// Encoded candidate page bytes hashed.
    pub bytes_hashed: u64,
    /// Entries examined inside selected leaves.
    pub rows_examined: u64,
    /// Page hits in this authority's bounded cache.
    pub cache_hits: u64,
}

impl Work {
    /// Accumulates attempted index work across recovery phases.
    pub fn add(&mut self, other: &Self) {
        self.head_reads += other.head_reads;
        self.range_reads += other.range_reads;
        self.bytes_read += other.bytes_read;
        self.put_attempts += other.put_attempts;
        self.put_bytes += other.put_bytes;
        self.nodes_authenticated += other.nodes_authenticated;
        self.nodes_hashed += other.nodes_hashed;
        self.bytes_hashed += other.bytes_hashed;
        self.rows_examined += other.rows_examined;
        self.cache_hits += other.cache_hits;
    }
}

/// Small schema result for the experiment; not a production catalog record codec.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    /// Stable identity derived from root and original request ID.
    pub id: String,
    /// Existing parent catalog identifier.
    pub catalog_id: String,
    /// Schema name.
    pub name: String,
}

/// Exact revision identity, authenticated against current HEAD or a selected pack.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Token {
    scope: String,
    revision: u64,
    logical_id: String,
    state: Ref,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    committed_at_ms: Option<i64>,
}
impl Token {
    /// Stable commit identity independent of the final state hash.
    pub fn logical_id(&self) -> &str {
        &self.logical_id
    }
    /// Logical revision; relocation does not advance it.
    pub fn revision(&self) -> u64 {
        self.revision
    }
    /// Authenticated state root, stable across packing.
    pub fn state_digest(&self) -> &str {
        &self.state.digest
    }

    /// Trusted writer time sampled before the original publication, in Unix milliseconds.
    /// This field only supplies evidence after the entire token matches selected history.
    pub fn committed_at_ms(&self) -> Option<i64> {
        self.committed_at_ms
    }

    fn validate(&self, scope: &str) -> Result<()> {
        index::validate_ref(&self.state)?;
        if self.scope != scope
            || !hex_hash(&self.logical_id)
            || self.committed_at_ms.is_some_and(|time| time <= 0)
        {
            return Err(invalid("revision token scope, identity or time"));
        }
        Ok(())
    }
}

/// Original-result ACK and request-local work.
#[derive(Clone, Debug)]
pub struct Outcome {
    /// Exact committed revision, including for a duplicate request.
    pub token: Token,
    /// Original schema result.
    pub schema: Schema,
    /// Whether a committed receipt was reused.
    pub duplicate: bool,
    /// Actual local and storage work.
    pub work: Work,
}

/// Ordered range result. `complete` proves exhaustion of the requested interval.
pub struct Scan {
    /// Live entries in ascending binary UTF-8 key order.
    pub entries: Vec<(String, Vec<u8>)>,
    /// False means the result stopped at the limit, never a proof of absence.
    pub complete: bool,
    /// Work including the authority pin and selected pages.
    pub work: Work,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PackRef {
    path: String,
    bytes: u64,
    index_bytes: usize,
    index_digest: String,
    first: u64,
    last: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    format: String,
    scope: String,
    current: Token,
    recent: Vec<Token>,
    inline: BTreeMap<String, String>,
    packs: Vec<PackRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive: Option<checkpoint::Archive>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Span {
    offset: u64,
    bytes: usize,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PackIndex {
    format: String,
    scope: String,
    roots: Vec<Token>,
    nodes: BTreeMap<String, Span>,
}

/// Charged cache occupancy and capacity eviction events; not resident memory.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct CacheStats {
    /// Encoded bytes and reference overhead currently charged.
    pub charged_bytes: usize,
    /// Highest observed charge; never exceeds the configured cache budget.
    pub peak_charged_bytes: usize,
    /// Admissions that required reclaiming cache capacity.
    pub eviction_events: u64,
    /// Entries removed during capacity reclamation.
    pub evicted_entries: u64,
    /// Whole-cache resets performed by the eviction policy.
    pub clear_all_events: u64,
}

#[derive(Default)]
struct Cache {
    bytes: usize,
    stats: CacheStats,
    clock: u64,
    nodes: BTreeMap<String, (Ref, Arc<Node>, usize, u64)>,
    indexes: BTreeMap<String, (PackRef, Arc<PackIndex>, usize, u64)>,
    checkpoints: checkpoint::CachedPages,
}
impl Cache {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }
    fn reserve(&mut self, charge: usize) -> bool {
        if charge > CACHE_BYTES {
            return false;
        }
        if self.bytes + charge > CACHE_BYTES {
            self.stats.eviction_events += 1;
            while self.bytes + charge > CACHE_BYTES {
                let oldest = self
                    .nodes
                    .iter()
                    .map(|(key, (_, _, _, stamp))| (*stamp, 0, key.as_str()))
                    .chain(
                        self.indexes
                            .iter()
                            .map(|(key, (_, _, _, stamp))| (*stamp, 1, key.as_str())),
                    )
                    .chain(
                        self.checkpoints
                            .iter()
                            .map(|(key, (_, _, _, stamp))| (*stamp, 2, key.as_str())),
                    )
                    .min()
                    .map(|(_, kind, key)| (kind, key.to_owned()));
                let Some((kind, key)) = oldest else {
                    return false;
                };
                let removed = match kind {
                    0 => self.nodes.remove(&key).map(|(_, _, charge, _)| charge),
                    1 => self.indexes.remove(&key).map(|(_, _, charge, _)| charge),
                    _ => self
                        .checkpoints
                        .remove(&key)
                        .map(|(_, _, charge, _)| charge),
                };
                let Some(removed) = removed else {
                    return false;
                };
                self.bytes -= removed;
                self.stats.evicted_entries += 1;
            }
        }
        self.bytes += charge;
        self.stats.peak_charged_bytes = self.stats.peak_charged_bytes.max(self.bytes);
        true
    }
}
struct Context {
    storage: ScopedStorage,
    store: ScopedAuthorityStore,
    scope: String,
    cache: Mutex<Cache>,
    framed: bool,
}

/// Experimental authority with one independently bounded immutable-page cache.
#[derive(Clone)]
pub struct Authority {
    context: Arc<Context>,
}

struct Session {
    read_paths: Option<std::collections::BTreeSet<String>>,
    immutable_reads: Option<ScopedAuthorityStore>,
    head: Head,
    version: String,
    pending: BTreeMap<String, Vec<u8>>,
    indexes: BTreeMap<String, Arc<PackIndex>>,
    checkpoints: checkpoint::Pages,
    work: Work,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    catalog: String,
    name: String,
    schema: Schema,
    revision: u64,
}

/// A completely rendered mutation, owned by its originating authority instance.
pub struct Prepared {
    owner: Arc<Context>,
    session: Session,
    request: String,
    receipt: Receipt,
    outcome: Outcome,
    bytes: Option<Bytes>,
}

fn component(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    {
        return Err(invalid(
            "fixture identifiers require 1..64 ASCII letters, digits, _ or -",
        ));
    }
    Ok(())
}
fn schema_key(catalog: &str, name: &str) -> String {
    format!("schema/name/{catalog}/{name}")
}
fn row_key(id: &str) -> String {
    format!("schema/row/{id}")
}
fn page_path(digest: &str) -> String {
    format!("experiments/indexed-journal-v3/pages/{digest}.json")
}
fn hex_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn validate_pack_reference(pack: &PackRef) -> Result<()> {
    if !pack
        .path
        .strip_prefix("experiments/indexed-journal-v3/packs/")
        .and_then(|p| p.strip_suffix(".bin"))
        .is_some_and(hex_hash)
        || !hex_hash(&pack.index_digest)
        || pack.bytes > MAX_PACK_BYTES as u64
        || pack.index_bytes == 0
        || pack.index_bytes > MAX_PACK_INDEX_BYTES
        || pack.index_bytes as u64 > pack.bytes
        || pack.last < pack.first
    {
        return Err(invalid("pack reference"));
    }
    Ok(())
}

/// One bounded HEAD snapshot and the physical location of its selected root.
pub struct VerifiedHeadSnapshot {
    /// Original authenticated HEAD bytes.
    pub bytes: Bytes,
    /// Metadata bound to the same bytes by the storage backend.
    pub meta: ObjectMeta,
    /// Whether the root is embedded in these HEAD bytes.
    pub root_inline: bool,
}

impl Authority {
    /// Binds one workspace/metastore root. No process-global backend or cache exists.
    pub fn new(storage: ScopedStorage) -> Self {
        Self::with_head_codec(storage, false)
    }

    /// Opts an isolated fixture root into physical HEAD framing.
    ///
    /// Never converts an existing JSON root. Every reader/writer must explicitly
    /// use this constructor; codec mismatches fail closed at the same HEAD key.
    /// Logical pages, tokens, packs and checkpoint formats remain unchanged.
    pub fn new_framed_fixture(storage: ScopedStorage) -> Self {
        Self::new_framed(storage)
    }

    /// Binds one explicitly selected framed authority; never converts an existing root.
    pub fn new_framed(storage: ScopedStorage) -> Self {
        Self::with_head_codec(storage, true)
    }

    /// Publishes an empty initial revision in one create-only HEAD write.
    /// Existing state is never adopted or overwritten; the allocation owner
    /// reconciles unknown outcomes under its own provisioning fence.
    pub async fn initialize_empty(&self) -> Result<Token> {
        let (root, pages) = index::bulk(&self.context.scope, BTreeMap::new())?;
        let inline = pages
            .into_iter()
            .map(|(key, bytes)| (key, byte_string::encode(&bytes)))
            .collect();
        self.publish_genesis(root, inline).await
    }

    /// Reads a fresh selection and authenticates its root page, including empty roots.
    /// This checks the root's availability, not every descendant or retained revision.
    pub async fn verify_current_root(&self) -> Result<Work> {
        self.verify_head_snapshot(MAX_HEAD_BYTES)
            .await
            .map(|(_, work)| work)
    }

    /// Returns the original bounded HEAD bytes and version after verifying their root.
    /// A later mutation must still compare against this exact version.
    pub async fn verified_head_snapshot(&self, max_bytes: usize) -> Result<(Bytes, ObjectMeta)> {
        let head = self.verified_head_with_root_location(max_bytes).await?;
        Ok((head.bytes, head.meta))
    }

    /// Verifies HEAD and reports whether its root was carried inside the snapshot.
    /// Call on a fresh authority to verify without reusing cached immutable pages.
    pub async fn verified_head_with_root_location(
        &self,
        max_bytes: usize,
    ) -> Result<VerifiedHeadSnapshot> {
        self.verify_head_snapshot(max_bytes)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    async fn verify_head_snapshot(&self, max_bytes: usize) -> Result<(VerifiedHeadSnapshot, Work)> {
        let (bytes, meta) = self.read_head_snapshot(max_bytes).await?;
        let mut session = self.head_session(&bytes, meta.version.clone())?;
        let root = session.head.current.state.clone();
        let root_inline = session.head.inline.contains_key(&root.digest);
        self.node(&root, &mut session).await?;
        Ok((
            VerifiedHeadSnapshot {
                bytes,
                meta,
                root_inline,
            },
            session.work,
        ))
    }

    fn with_head_codec(storage: ScopedStorage, framed: bool) -> Self {
        let scope = storage.scope().prefix();
        Self {
            context: Arc::new(Context {
                store: ScopedAuthorityStore::new(storage.clone().into()),
                storage,
                scope,
                cache: Mutex::default(),
                framed,
            }),
        }
    }

    /// Checks backend identity, prefix and scope before sharing gate evidence.
    pub fn matches_storage(&self, storage: &ScopedStorage) -> bool {
        self.context.storage.same_root(storage)
    }

    /// Pins and validates a fresh physical selection for diagnostics.
    ///
    /// Returns its version and selected immutable pack paths. This is an
    /// independent observation, not a snapshot shared with earlier point reads.
    /// It authenticates the HEAD inventory; pack bytes are checked on reads.
    pub async fn selected_pack_paths(&self) -> Result<(String, Vec<String>)> {
        let selected = self.pin().await?;
        Ok((
            selected.version,
            selected
                .head
                .packs
                .into_iter()
                .map(|pack| pack.path)
                .collect(),
        ))
    }

    /// Bulk-loads a deterministic fixture before measurement; never used by a mutation.
    ///
    /// Existing authority objects cannot be overwritten. Partial initialization
    /// leaves unselected immutable objects and no new authoritative HEAD.
    pub async fn initialize_fixture(&self, catalog: &str, schemas: usize) -> Result<Token> {
        component(catalog)?;
        if schemas > 100_000 {
            return Err(Error::Backpressure("fixture exceeds 100,000 schemas"));
        }
        let mut rows = BTreeMap::new();
        rows.insert(
            format!("catalog/{catalog}"),
            Cell {
                generation: 0,
                expires_at_ms: None,
                value: Some(catalog.as_bytes().to_vec()),
            },
        );
        for i in 0..schemas {
            let schema = Schema {
                id: format!("seed_{i:06}"),
                catalog_id: catalog.into(),
                name: format!("existing_{i:06}"),
            };
            rows.insert(
                schema_key(catalog, &schema.name),
                Cell {
                    generation: 0,
                    expires_at_ms: None,
                    value: Some(schema.id.as_bytes().to_vec()),
                },
            );
            rows.insert(
                row_key(&schema.id),
                Cell {
                    generation: 0,
                    expires_at_ms: None,
                    value: Some(encode(&schema)?),
                },
            );
        }
        self.initialize_rows_fixture(
            rows.into_iter()
                .map(|(key, cell)| (key, cell.value.unwrap_or_default()))
                .collect(),
        )
        .await
    }

    /// Bulk-loads qualification rows before measurement, without warming the cache.
    /// This helper is not a production migration or restore entry point.
    pub async fn initialize_rows_fixture(&self, rows: BTreeMap<String, Vec<u8>>) -> Result<Token> {
        if rows.len() > 200_002 {
            return Err(Error::Backpressure("fixture row bound"));
        }
        self.initialize_fixture_cells(
            rows.into_iter().map(|(key, value)| (key, (value, None))),
            WIDTH,
        )
        .await
    }

    /// Bulk-loads catalog qualification rows and receipt expiry hints at a target page fill.
    #[cfg(feature = "test-utils")]
    pub async fn initialize_history_fixture(
        &self,
        rows: BTreeMap<String, (Vec<u8>, Option<i64>)>,
        fill: usize,
    ) -> Result<Token> {
        if rows.len() > 400_004 || !(WIDTH / 2..=WIDTH).contains(&fill) {
            return Err(Error::Backpressure("fixture history row or fill bound"));
        }
        self.initialize_fixture_cells(rows, fill).await
    }

    async fn initialize_fixture_cells(
        &self,
        rows: impl IntoIterator<Item = (String, (Vec<u8>, Option<i64>))>,
        fill: usize,
    ) -> Result<Token> {
        let rows = rows
            .into_iter()
            .map(|(key, (value, expires_at_ms))| {
                (
                    key,
                    Cell {
                        generation: 0,
                        expires_at_ms,
                        value: Some(value),
                    },
                )
            })
            .collect();
        let (root, pages) = index::bulk_with_fill(&self.context.scope, rows, fill)?;
        for (digest, bytes) in pages {
            self.immutable(&page_path(&digest), bytes).await?;
        }
        self.publish_genesis(root, BTreeMap::new()).await
    }

    async fn publish_genesis(&self, root: Ref, inline: BTreeMap<String, String>) -> Result<Token> {
        let token = Token {
            scope: self.context.scope.clone(),
            revision: 0,
            logical_id: index::commitment(
                &self.context.scope,
                b"bootstrap-identity",
                root.digest.as_bytes(),
            ),
            state: root,
            committed_at_ms: None,
        };
        let head = Head {
            format: FORMAT.into(),
            scope: self.context.scope.clone(),
            current: token.clone(),
            recent: vec![token.clone()],
            inline,
            packs: Vec::new(),
            archive: None,
        };
        let bytes = self.head_bytes(&head)?;
        match self
            .context
            .store
            .put(HEAD, bytes, AuthorityWritePrecondition::DoesNotExist)
            .await?
        {
            WriteResult::Success { .. } => Ok(token),
            WriteResult::PreconditionFailed { .. } => Err(Error::Conflict),
        }
    }

    async fn immutable(&self, path: &str, bytes: Vec<u8>) -> Result<Work> {
        if bytes.len() > MAX_PACK_BYTES {
            return Err(Error::Backpressure("immutable upload byte limit"));
        }
        let mut work = Work {
            put_attempts: 1,
            put_bytes: bytes.len() as u64,
            ..Work::default()
        };
        match self
            .context
            .store
            .put(
                path,
                Bytes::from(bytes.clone()),
                AuthorityWritePrecondition::DoesNotExist,
            )
            .await?
        {
            WriteResult::Success { .. } => Ok(work),
            WriteResult::PreconditionFailed { .. } => {
                let old = self
                    .context
                    .store
                    .get_range(path, 0..bytes.len() as u64 + 1)
                    .await?;
                work.range_reads += 1;
                work.bytes_read += old.len() as u64;
                if old.as_ref() != bytes {
                    return Err(invalid("immutable collision"));
                }
                Ok(work)
            }
        }
    }

    fn validate_head(&self, head: &Head) -> Result<()> {
        if !checkpoint::valid_format(head)
            || head.scope != self.context.scope
            || head.recent.len() > MAX_RECENT
            || head.packs.len() > MAX_PACKS
        {
            return Err(invalid("HEAD format, scope or inventory bound"));
        }
        head.current.validate(&head.scope)?;
        let mut next = if let Some(archive) = &head.archive {
            checkpoint::validate_archive(archive)?;
            archive.through + 1
        } else {
            0
        };
        for pack in &head.packs {
            validate_pack_reference(pack)?;
            if pack.first != next {
                return Err(invalid("pack revision continuity"));
            }
            next = pack
                .last
                .checked_add(1)
                .ok_or_else(|| invalid("revision overflow"))?;
        }
        for token in &head.recent {
            token.validate(&head.scope)?;
            if token.revision != next {
                return Err(invalid("recent revision continuity"));
            }
            next = next
                .checked_add(1)
                .ok_or_else(|| invalid("revision overflow"))?;
        }
        if next.checked_sub(1) != Some(head.current.revision)
            || head.recent.last().is_some_and(|t| t != &head.current)
        {
            return Err(invalid("current revision differs from selected roots"));
        }
        Ok(())
    }

    fn head_bytes(&self, head: &Head) -> Result<Bytes> {
        self.validate_head(head)?;
        let bytes = if self.context.framed {
            head_frame::encode_head(head)?
        } else {
            encode(head)?
        };
        if bytes.len() > MAX_HEAD_BYTES {
            return Err(Error::Backpressure("HEAD byte limit; pack before retry"));
        }
        Ok(Bytes::from(bytes))
    }

    async fn pin(&self) -> Result<Session> {
        let (bytes, meta) = self.read_head_snapshot(MAX_HEAD_BYTES).await?;
        self.head_session(&bytes, meta.version)
    }

    async fn read_head_snapshot(&self, max_bytes: usize) -> Result<(Bytes, ObjectMeta)> {
        let limit = max_bytes.min(MAX_HEAD_BYTES);
        let (bytes, meta) = self
            .context
            .store
            .get_bounded_with_meta(HEAD, limit)
            .await?;
        if bytes.len() > limit || bytes.len() as u64 != meta.size || meta.version.is_empty() {
            return Err(invalid("HEAD byte/version binding"));
        }
        Ok((bytes, meta))
    }

    fn head_session(&self, bytes: &[u8], version: String) -> Result<Session> {
        let head: Head = if self.context.framed {
            head_frame::decode_head(bytes)?
        } else {
            serde_json::from_slice(bytes)?
        };
        self.validate_head(&head)?;
        Ok(Session {
            read_paths: None,
            immutable_reads: None,
            head,
            version,
            pending: BTreeMap::new(),
            indexes: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
            work: Work {
                head_reads: 1,
                bytes_read: bytes.len() as u64,
                ..Work::default()
            },
        })
    }

    async fn range(&self, path: &str, range: Range<u64>, session: &mut Session) -> Result<Bytes> {
        if session.work.range_reads >= 32
            || session
                .work
                .bytes_read
                .saturating_add(range.end - range.start)
                > 512 * 1024
        {
            return Err(Error::Backpressure("selected read budget"));
        }
        session.work.range_reads += 1;
        let store = session
            .immutable_reads
            .as_ref()
            .unwrap_or(&self.context.store);
        let bytes = store.get_range(path, range).await?;
        if let Some(paths) = &mut session.read_paths {
            paths.insert(path.to_owned());
        }
        session.work.bytes_read += bytes.len() as u64;
        Ok(bytes)
    }

    async fn pack_index(
        &self,
        reference: &PackRef,
        session: &mut Session,
    ) -> Result<Arc<PackIndex>> {
        if let Some(index) = session.indexes.get(&reference.index_digest) {
            return Ok(index.clone());
        }
        {
            let mut cache = self
                .context
                .cache
                .lock()
                .map_err(|_| invalid("cache lock"))?;
            let stamp = cache.tick();
            if let Some((owner, index, _, touched)) = cache.indexes.get_mut(&reference.index_digest)
            {
                if owner != reference {
                    return Err(invalid("cached pack owner differs"));
                }
                *touched = stamp;
                session
                    .indexes
                    .insert(reference.index_digest.clone(), index.clone());
                return Ok(index.clone());
            }
        }
        let bytes = self
            .range(&reference.path, 0..reference.index_bytes as u64, session)
            .await?;
        let index = self.decode_pack_index(reference, &bytes)?;
        self.cache_index(reference, index.clone())?;
        session
            .indexes
            .insert(reference.index_digest.clone(), index.clone());
        Ok(index)
    }

    fn decode_pack_index(&self, reference: &PackRef, bytes: &[u8]) -> Result<Arc<PackIndex>> {
        if bytes.len() != reference.index_bytes
            || index::commitment(&self.context.scope, b"pack-index", bytes)
                != reference.index_digest
        {
            return Err(invalid("pack index digest"));
        }
        let index: PackIndex = serde_json::from_slice(bytes)?;
        if index.format != FORMAT
            || index.scope != self.context.scope
            || index.roots.is_empty()
            || index.roots.len() > MAX_RECENT
            || index.nodes.len() > 2048
        {
            return Err(invalid("pack index scope or bound"));
        }
        let mut next = reference.first;
        for root in &index.roots {
            root.validate(&self.context.scope)?;
            if root.revision != next {
                return Err(invalid("pack root continuity"));
            }
            next = next
                .checked_add(1)
                .ok_or_else(|| invalid("revision overflow"))?;
        }
        if next.checked_sub(1) != Some(reference.last) {
            return Err(invalid("pack revision extent"));
        }
        let mut offset = 0_u64;
        for (digest, span) in &index.nodes {
            if !hex_hash(digest)
                || span.offset != offset
                || span.bytes == 0
                || span.bytes > MAX_NODE_BYTES
            {
                return Err(invalid("pack node extent"));
            }
            offset = offset
                .checked_add(span.bytes as u64)
                .ok_or_else(|| invalid("pack offset overflow"))?;
        }
        if offset + reference.index_bytes as u64 != reference.bytes {
            return Err(invalid("pack byte coverage"));
        }
        Ok(Arc::new(index))
    }

    async fn node(&self, reference: &Ref, session: &mut Session) -> Result<Arc<Node>> {
        index::validate_ref(reference)?;
        if let Some(bytes) = session.pending.get(&reference.digest) {
            return Ok(Arc::new(index::decode(
                &self.context.scope,
                reference,
                bytes,
                &mut session.work,
            )?));
        }
        {
            let mut cache = self
                .context
                .cache
                .lock()
                .map_err(|_| invalid("cache lock"))?;
            let stamp = cache.tick();
            if let Some((owner, node, _, touched)) = cache.nodes.get_mut(&reference.digest) {
                if owner != reference {
                    return Err(invalid("cached page owner differs"));
                }
                *touched = stamp;
                session.work.cache_hits += 1;
                return Ok(node.clone());
            }
        }
        let bytes = if let Some(bytes) = session.head.inline.get(&reference.digest) {
            if bytes.len() > MAX_NODE_BYTES.div_ceil(3) * 4 {
                return Err(invalid("inline page byte bound"));
            }
            byte_string::decode(bytes, MAX_NODE_BYTES)?
        } else {
            let mut selected = None;
            for pack in session.head.packs.clone().iter().rev() {
                let index = self.pack_index(pack, session).await?;
                if let Some(span) = index.nodes.get(&reference.digest) {
                    let offset = pack.index_bytes as u64 + span.offset;
                    let bytes = self
                        .range(&pack.path, offset..offset + span.bytes as u64, session)
                        .await?;
                    if bytes.len() != span.bytes {
                        return Err(invalid("short packed page"));
                    }
                    selected = Some(bytes.to_vec());
                    break;
                }
            }
            match selected {
                Some(bytes) => bytes,
                None => {
                    if let Some(bytes) = self.archived_page(reference, session).await? {
                        bytes.to_vec()
                    } else {
                        let bytes = self
                            .range(
                                &page_path(&reference.digest),
                                0..reference.bytes as u64,
                                session,
                            )
                            .await?;
                        bytes.to_vec()
                    }
                }
            }
        };
        let node = Arc::new(index::decode(
            &self.context.scope,
            reference,
            &bytes,
            &mut session.work,
        )?);
        self.cache_node(reference, node.clone(), bytes.len())?;
        Ok(node)
    }

    fn cache_node(&self, reference: &Ref, node: Arc<Node>, bytes: usize) -> Result<()> {
        let charge = bytes + reference.first.len() + reference.last.len() + 256;
        let mut cache = self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?;
        if !cache.nodes.contains_key(&reference.digest) && cache.reserve(charge) {
            let stamp = cache.tick();
            cache.nodes.insert(
                reference.digest.clone(),
                (reference.clone(), node, charge, stamp),
            );
        }
        Ok(())
    }

    fn cache_index(&self, reference: &PackRef, index: Arc<PackIndex>) -> Result<()> {
        let charge = reference.index_bytes + reference.path.len() + 256;
        let mut cache = self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?;
        if !cache.indexes.contains_key(&reference.index_digest) && cache.reserve(charge) {
            let stamp = cache.tick();
            cache.indexes.insert(
                reference.index_digest.clone(),
                (reference.clone(), index, charge, stamp),
            );
        }
        Ok(())
    }

    async fn value(&self, root: &Ref, key: &str, session: &mut Session) -> Result<Option<Vec<u8>>> {
        Ok(self
            .cell(root, key, session)
            .await?
            .and_then(|cell| cell.value))
    }

    async fn cell(&self, root: &Ref, key: &str, session: &mut Session) -> Result<Option<Cell>> {
        let mut current = root.clone();
        loop {
            if current.count == 0 || key < current.first.as_str() || key > current.last.as_str() {
                return Ok(None);
            }
            let node = self.node(&current, session).await?;
            match node.as_ref() {
                Node::Leaf(entries) => {
                    session.work.rows_examined += entries.len() as u64;
                    return Ok(entries
                        .iter()
                        .find(|(k, _)| k == key)
                        .map(|(_, c)| c.clone()));
                }
                Node::Branch(children) => {
                    current = children
                        .get(index::choose(children, key)?)
                        .ok_or_else(|| invalid("child missing"))?
                        .clone();
                }
            }
        }
    }

    async fn insert(
        &self,
        root: &Ref,
        key: String,
        cell: Cell,
        session: &mut Session,
    ) -> Result<Vec<Ref>> {
        let node = self.node(root, session).await?;
        match node.as_ref() {
            Node::Leaf(entries) => {
                let mut entries = entries.clone();
                session.work.rows_examined += entries.len() as u64;
                match entries.binary_search_by(|(k, _)| k.cmp(&key)) {
                    Ok(index) => {
                        entries[index].1 = cell;
                    }
                    Err(index) => entries.insert(index, (key, cell)),
                }
                let chunks: Vec<_> = if entries.len() <= WIDTH {
                    vec![entries]
                } else {
                    let right = entries.split_off(entries.len() / 2);
                    vec![entries, right]
                };
                chunks
                    .into_iter()
                    .map(|entries| {
                        index::store_node(
                            &self.context.scope,
                            Node::Leaf(entries),
                            &mut session.pending,
                            &mut session.work,
                        )
                    })
                    .collect()
            }
            Node::Branch(children) => {
                let mut children = children.clone();
                let position = index::choose(&children, &key)?;
                let child = children
                    .get(position)
                    .ok_or_else(|| invalid("child missing"))?
                    .clone();
                let replacement = Box::pin(self.insert(&child, key, cell, session)).await?;
                children.splice(position..position + 1, replacement);
                let chunks: Vec<_> = if children.len() <= WIDTH {
                    vec![children]
                } else {
                    let right = children.split_off(children.len() / 2);
                    vec![children, right]
                };
                chunks
                    .into_iter()
                    .map(|children| {
                        index::store_node(
                            &self.context.scope,
                            Node::Branch(children),
                            &mut session.pending,
                            &mut session.work,
                        )
                    })
                    .collect()
            }
        }
    }

    fn reachable_pending(
        &self,
        reference: &Ref,
        session: &mut Session,
        out: &mut BTreeMap<String, String>,
    ) -> Result<()> {
        let Some(bytes) = session.pending.get(&reference.digest).cloned() else {
            return Ok(());
        };
        let node = index::decode(&self.context.scope, reference, &bytes, &mut session.work)?;
        // Candidate bytes are reusable by digest; only selected roots grant read authority.
        self.cache_node(reference, Arc::new(node.clone()), bytes.len())?;
        out.insert(reference.digest.clone(), byte_string::encode(&bytes));
        if let Node::Branch(children) = node {
            for child in children {
                self.reachable_pending(&child, session, out)?;
            }
        }
        Ok(())
    }

    async fn selected_token(&self, revision: u64, session: &mut Session) -> Result<Option<Token>> {
        if let Some(token) = session.head.recent.iter().find(|t| t.revision == revision) {
            return Ok(Some(token.clone()));
        }
        for pack in session.head.packs.clone() {
            if (pack.first..=pack.last).contains(&revision) {
                let index = self.pack_index(&pack, session).await?;
                return Ok(index.roots.iter().find(|t| t.revision == revision).cloned());
            }
        }
        self.archived_token(revision, session).await
    }

    async fn token(&self, token: &Token, session: &mut Session) -> Result<()> {
        if token.scope != self.context.scope {
            return Err(invalid("token scope"));
        }
        if self.selected_token(token.revision, session).await?.as_ref() == Some(token) {
            Ok(())
        } else {
            Err(invalid("revision not selected"))
        }
    }

    /// Prepares a schema-shaped mutation using authenticated point inputs only.
    /// Production authorization is deliberately outside this experimental interface.
    pub async fn prepare_create(
        &self,
        catalog: &str,
        name: &str,
        request: &str,
    ) -> Result<Prepared> {
        component(catalog)?;
        component(name)?;
        component(request)?;
        let mut session = self.pin().await?;
        let current = session.head.current.clone();
        let receipt_key = format!("receipt/{request}");
        if let Some(bytes) = self
            .value(&current.state, &receipt_key, &mut session)
            .await?
        {
            let receipt: Receipt = serde_json::from_slice(&bytes)?;
            if receipt.catalog != catalog || receipt.name != name {
                return Err(invalid("request payload changed"));
            }
            let token = self
                .selected_token(receipt.revision, &mut session)
                .await?
                .ok_or_else(|| invalid("receipt revision unavailable"))?;
            let outcome = Outcome {
                token,
                schema: receipt.schema.clone(),
                duplicate: true,
                work: session.work.clone(),
            };
            return Ok(Prepared {
                owner: self.context.clone(),
                session,
                request: request.into(),
                receipt,
                outcome,
                bytes: None,
            });
        }
        if self
            .value(&current.state, &format!("catalog/{catalog}"), &mut session)
            .await?
            .is_none()
        {
            return Err(invalid("parent catalog missing"));
        }
        if self
            .value(&current.state, &schema_key(catalog, name), &mut session)
            .await?
            .is_some()
        {
            return Err(invalid("schema name occupied"));
        }
        if session.head.recent.len() >= MAX_RECENT {
            return Err(Error::Backpressure("revision tail full; pack before retry"));
        }
        let revision = current
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("revision overflow"))?;
        let schema = Schema {
            id: index::commitment(&self.context.scope, b"schema-id", request.as_bytes()),
            catalog_id: catalog.into(),
            name: name.into(),
        };
        let receipt = Receipt {
            catalog: catalog.into(),
            name: name.into(),
            schema: schema.clone(),
            revision,
        };
        let writes = BTreeMap::from([
            (schema_key(catalog, name), schema.id.as_bytes().to_vec()),
            (row_key(&schema.id), encode(&schema)?),
            (receipt_key, encode(&receipt)?),
            (format!("intent/{revision:020}/{request}"), encode(&schema)?),
        ]);
        let mut root = current.state;
        for (key, value) in writes {
            let mut roots = self
                .insert(
                    &root,
                    key,
                    Cell {
                        generation: revision,
                        expires_at_ms: None,
                        value: Some(value),
                    },
                    &mut session,
                )
                .await?;
            root = if roots.len() == 1 {
                roots
                    .pop()
                    .ok_or_else(|| invalid("candidate root absent"))?
            } else {
                index::store_node(
                    &self.context.scope,
                    Node::Branch(roots),
                    &mut session.pending,
                    &mut session.work,
                )?
            };
        }
        let token = Token {
            scope: self.context.scope.clone(),
            revision,
            logical_id: logical_id(&self.context.scope, &session.version, revision)?,
            state: root,
            committed_at_ms: None,
        };
        let mut reachable = BTreeMap::new();
        self.reachable_pending(&token.state, &mut session, &mut reachable)?;
        session.head.inline.extend(reachable);
        session.head.current = token.clone();
        session.head.recent.push(token.clone());
        let bytes = Some(self.head_bytes(&session.head)?);
        let outcome = Outcome {
            token,
            schema,
            duplicate: false,
            work: session.work.clone(),
        };
        Ok(Prepared {
            owner: self.context.clone(),
            session,
            request: request.into(),
            receipt,
            outcome,
            bytes,
        })
    }

    /// Publishes a rendered command with the exact selected HEAD version.
    /// A lost response returns success only after authenticated receipt recovery.
    pub async fn publish(&self, mut prepared: Prepared) -> Result<Outcome> {
        if !Arc::ptr_eq(&self.context, &prepared.owner) {
            return Err(invalid("prepared command belongs to another authority"));
        }
        let Some(bytes) = prepared.bytes else {
            return Ok(prepared.outcome);
        };
        prepared.outcome.work.put_attempts += 1;
        prepared.outcome.work.put_bytes += bytes.len() as u64;
        match self
            .context
            .store
            .put(
                HEAD,
                bytes,
                AuthorityWritePrecondition::MatchesVersion(prepared.session.version),
            )
            .await
        {
            Ok(WriteResult::Success { .. }) => Ok(prepared.outcome),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(Error::Conflict),
            Err(_) => {
                let replay = self
                    .prepare_create(
                        &prepared.receipt.catalog,
                        &prepared.receipt.name,
                        &prepared.request,
                    )
                    .await;
                match replay {
                    Ok(replay)
                        if replay.outcome.duplicate
                            && replay.outcome.token == prepared.outcome.token
                            && replay.outcome.schema == prepared.outcome.schema =>
                    {
                        let mut outcome = replay.outcome;
                        outcome.work.add(&prepared.outcome.work);
                        Ok(outcome)
                    }
                    _ => Err(Error::Ambiguous),
                }
            }
        }
    }

    /// Creates a schema atomically with its name index, original receipt and intent.
    pub async fn create_schema(&self, catalog: &str, name: &str, request: &str) -> Result<Outcome> {
        self.publish(self.prepare_create(catalog, name, request).await?)
            .await
    }

    /// Resolves one key at an authenticated exact revision without replay.
    pub async fn get_at(&self, token: &Token, key: &str) -> Result<(Option<Vec<u8>>, Work)> {
        if key.len() > index::MAX_KEY_BYTES {
            return Err(invalid("lookup key byte bound"));
        }
        let mut session = self.pin().await?;
        self.token(token, &mut session).await?;
        let value = self.value(&token.state, key, &mut session).await?;
        Ok((value, session.work))
    }

    /// Resolves 1..=128 keys in input order against one authenticated exact revision.
    ///
    /// One request-local selection shares pack indexes and checkpoint pages.
    /// Failure returns no partial result. This neither protects a retained root
    /// from reclamation nor supplies production authorization or token admission.
    pub async fn get_many_at(
        &self,
        token: &Token,
        keys: &[&str],
    ) -> Result<(Vec<Option<Vec<u8>>>, Work)> {
        self.get_many_at_with(token, keys, |_| Ok(())).await
    }

    /// Applies the caller's read policy to one authenticated selection.
    ///
    /// The policy receives whether the exact token was current in the pinned HEAD.
    /// It runs after membership validation and again before values are returned.
    pub async fn get_many_at_with(
        &self,
        token: &Token,
        keys: &[&str],
        mut check: impl FnMut(bool) -> Result<()> + Send,
    ) -> Result<(Vec<Option<Vec<u8>>>, Work)> {
        if keys.is_empty() || keys.len() > 128 {
            return Err(invalid("lookup key count bound"));
        }
        if token.scope != self.context.scope {
            return Err(invalid("token scope"));
        }
        if keys.iter().any(|key| key.len() > index::MAX_KEY_BYTES) {
            return Err(invalid("lookup key byte bound"));
        }
        let mut session = self.pin().await?;
        self.token(token, &mut session).await?;
        let is_current = &session.head.current == token;
        check(is_current)?;
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            values.push(self.value(&token.state, key, &mut session).await?);
        }
        check(is_current)?;
        Ok((values, session.work))
    }

    async fn scan_node(
        &self,
        root: &Ref,
        start: &str,
        end: &str,
        limit: usize,
        out: &mut Vec<(String, Vec<u8>)>,
        session: &mut Session,
    ) -> Result<bool> {
        if root.count == 0 || root.last.as_str() < start || root.first.as_str() >= end {
            return Ok(true);
        }
        if out.len() == limit {
            return Ok(false);
        }
        let node = self.node(root, session).await?;
        match node.as_ref() {
            Node::Leaf(entries) => {
                session.work.rows_examined += entries.len() as u64;
                for (key, cell) in entries {
                    if key.as_str() >= start
                        && key.as_str() < end
                        && let Some(value) = &cell.value
                    {
                        if out.len() == limit {
                            return Ok(false);
                        }
                        out.push((key.clone(), value.clone()));
                    }
                }
                Ok(true)
            }
            Node::Branch(children) => {
                for child in children {
                    if !Box::pin(self.scan_node(child, start, end, limit, out, session)).await? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }

    /// Reads a half-open authenticated interval, failing when its read budget is exhausted.
    pub async fn scan_at(
        &self,
        token: &Token,
        start: &str,
        end: &str,
        limit: usize,
    ) -> Result<Scan> {
        if start.len() > index::MAX_KEY_BYTES
            || end.len() > index::MAX_KEY_BYTES
            || !(1..=128).contains(&limit)
        {
            return Err(invalid("range byte or row limit"));
        }
        let mut session = self.pin().await?;
        self.token(token, &mut session).await?;
        let mut entries = Vec::new();
        let complete = start >= end
            || self
                .scan_node(&token.state, start, end, limit, &mut entries, &mut session)
                .await?;
        Ok(Scan {
            entries,
            complete,
            work: session.work,
        })
    }

    /// Relocates the bounded journal into one indexed immutable pack and selects it.
    /// Requires a checkpoint first when four active packs are selected; the explicit
    /// `pack_with_checkpoint` operation can stage both under one selection CAS.
    pub async fn pack(&self) -> Result<Work> {
        let mut session = self.pin().await?;
        if session.head.recent.is_empty() {
            return Ok(session.work);
        }
        if session.head.packs.len() >= MAX_PACKS {
            return Err(Error::Backpressure(
                "selected pack limit; checkpoint first or use pack_with_checkpoint",
            ));
        }
        let (reference, bytes, index) = self.stage_pack(&mut session.head)?;
        self.head_bytes(&session.head)?;
        session
            .work
            .add(&self.immutable(&reference.path, bytes).await?);
        self.cache_index(&reference, Arc::new(index))?;
        self.select_pack(session, reference, None)
            .await
            .map(|(work, _)| work)
    }

    fn stage_pack(&self, head: &mut Head) -> Result<(PackRef, Vec<u8>, PackIndex)> {
        let mut pages = BTreeMap::new();
        for (digest, value) in &head.inline {
            pages.insert(digest.clone(), byte_string::decode(value, MAX_NODE_BYTES)?);
        }
        let candidate = self.render_pack(head.recent.clone(), pages)?;
        head.packs.push(candidate.0.clone());
        head.recent.clear();
        head.inline.clear();
        Ok(candidate)
    }

    fn render_pack(
        &self,
        roots: Vec<Token>,
        pages: BTreeMap<String, Vec<u8>>,
    ) -> Result<(PackRef, Vec<u8>, PackIndex)> {
        if roots.is_empty() || roots.len() > MAX_RECENT || pages.len() > 2048 {
            return Err(Error::Backpressure("merged pack inventory limit"));
        }
        let mut payload = Vec::new();
        let mut spans = BTreeMap::new();
        for (digest, bytes) in pages {
            if bytes.is_empty()
                || bytes.len() > MAX_NODE_BYTES
                || index::digest(&self.context.scope, &bytes) != digest
            {
                return Err(invalid("packed page digest or byte bound"));
            }
            if payload.len() + bytes.len() > MAX_PACK_BYTES {
                return Err(Error::Backpressure("pack byte limit"));
            }
            spans.insert(
                digest,
                Span {
                    offset: payload.len() as u64,
                    bytes: bytes.len(),
                },
            );
            payload.extend(bytes);
        }
        let index = PackIndex {
            format: FORMAT.into(),
            scope: self.context.scope.clone(),
            roots,
            nodes: spans,
        };
        let mut bytes = encode(&index)?;
        let index_bytes = bytes.len();
        if index_bytes > MAX_PACK_INDEX_BYTES || bytes.len() + payload.len() > MAX_PACK_BYTES {
            return Err(Error::Backpressure("pack byte limit"));
        }
        let index_digest = index::commitment(&self.context.scope, b"pack-index", &bytes);
        bytes.extend(payload);
        let path = format!(
            "experiments/indexed-journal-v3/packs/{}.bin",
            index::commitment(&self.context.scope, b"pack", &bytes)
        );
        let reference = PackRef {
            path: path.clone(),
            bytes: bytes.len() as u64,
            index_bytes,
            index_digest,
            first: index
                .roots
                .first()
                .ok_or_else(|| invalid("empty pack roots"))?
                .revision,
            last: index
                .roots
                .last()
                .ok_or_else(|| invalid("empty pack roots"))?
                .revision,
        };
        Ok((reference, bytes, index))
    }

    async fn select_pack(
        &self,
        mut session: Session,
        reference: PackRef,
        checkpoint: Option<(checkpoint::Archive, String)>,
    ) -> Result<(Work, Option<Successor>)> {
        let bytes = self.head_bytes(&session.head)?;
        session.work.put_attempts += 1;
        session.work.put_bytes += bytes.len() as u64;
        match self
            .context
            .store
            .put(
                HEAD,
                bytes,
                AuthorityWritePrecondition::MatchesVersion(session.version),
            )
            .await
        {
            Ok(WriteResult::Success { version }) => Ok((
                session.work,
                Successor::selected(self.context.clone(), session.head, version),
            )),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(Error::Conflict),
            Err(_) => {
                let current = self.pin().await?;
                session.work.add(&current.work);
                if current.head.packs.iter().any(|p| p == &reference)
                    && checkpoint.as_ref().is_none_or(|(archive, retired)| {
                        current.head.archive.as_ref() == Some(archive)
                            && current.head.packs.iter().all(|pack| &pack.path != retired)
                    })
                {
                    // Recovery witnesses prove maintenance, not a direct versioned ACK.
                    // Require the next mutation to re-pin rather than mint a continuation.
                    Ok((session.work, None))
                } else {
                    Err(Error::Ambiguous)
                }
            }
        }
    }

    /// Merges one eligible adjacent pair, retaining all exact roots and page bytes.
    /// Reads at most two 4-MiB packs plus one byte each; writes one pack and one CAS.
    /// No deletion occurs. Eight-root packs and four selected packs remain hard bounds.
    pub async fn consolidate(&self) -> Result<Work> {
        self.consolidate_observed(None).await
    }

    /// Same operation; `seen` records the pinned HEAD version and selected pair
    /// before any read of an input or any PUT, for fixture-only attempt binding.
    async fn consolidate_observed(
        &self,
        seen: Option<&Mutex<Option<retention::Base>>>,
    ) -> Result<Work> {
        let mut session = self.pin().await?;
        let pair = session
            .head
            .packs
            .windows(2)
            .position(|packs| {
                packs[1]
                    .last
                    .checked_sub(packs[0].first)
                    .is_some_and(|span| span < MAX_RECENT as u64)
            })
            .ok_or(Error::Backpressure(
                "no adjacent packs fit retained-root bound",
            ))?;
        let selected = session.head.packs[pair..pair + 2].to_vec();
        if let Some(seen) = seen {
            *seen.lock().map_err(|_| invalid("observer lock"))? = Some(retention::Base {
                version: session.version.clone(),
                inputs: selected.iter().map(|pack| pack.path.clone()).collect(),
                output: None,
            });
        }
        let mut roots = Vec::new();
        let mut pages: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for reference in selected {
            session.work.range_reads += 1;
            let bytes = self
                .context
                .store
                .get_range(&reference.path, 0..reference.bytes + 1)
                .await?;
            session.work.bytes_read += bytes.len() as u64;
            if bytes.len() as u64 != reference.bytes
                || format!(
                    "experiments/indexed-journal-v3/packs/{}.bin",
                    index::commitment(&self.context.scope, b"pack", &bytes)
                ) != reference.path
            {
                return Err(invalid("consolidation pack digest or extent"));
            }
            let index = self.decode_pack_index(&reference, &bytes[..reference.index_bytes])?;
            roots.extend(index.roots.iter().cloned());
            for (digest, span) in &index.nodes {
                let start = reference.index_bytes + span.offset as usize;
                let value = bytes[start..start + span.bytes].to_vec();
                if let Some(previous) = pages.get(digest) {
                    if previous != &value {
                        return Err(invalid("consolidation page collision"));
                    }
                } else {
                    pages.insert(digest.clone(), value);
                }
            }
        }
        let (reference, bytes, index) = self.render_pack(roots, pages)?;
        if let Some(seen) = seen
            && let Some(base) = seen.lock().map_err(|_| invalid("observer lock"))?.as_mut()
        {
            base.output = Some(reference.path.clone());
        }
        // Render and bound the selected layout before uploading any candidate.
        session
            .head
            .packs
            .splice(pair..pair + 2, [reference.clone()]);
        self.head_bytes(&session.head)?;
        session
            .work
            .add(&self.immutable(&reference.path, bytes).await?);
        self.cache_index(&reference, Arc::new(index))?;
        self.select_pack(session, reference, None)
            .await
            .map(|(work, _)| work)
    }

    /// Observes cache pressure without changing recency, authority or read freshness.
    pub fn cache_stats(&self) -> Result<CacheStats> {
        let cache = self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?;
        Ok(CacheStats {
            charged_bytes: cache.bytes,
            ..cache.stats
        })
    }

    /// Encoded page and directory ownership charged to this cache (not process RSS).
    pub fn cached_bytes(&self) -> Result<usize> {
        Ok(self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?
            .bytes)
    }
}

#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod cache_test_support;

#[cfg(test)]
mod cache_tests {
    use super::*;

    #[tokio::test]
    async fn empty_bootstrap_is_one_create_only_publication_and_remains_readable() -> Result<()> {
        for framed in [false, true] {
            let backend = Arc::new(cache_test_support::Backend::default());
            let storage = backend.storage("empty");
            let authority = Authority::with_head_codec(storage.clone(), framed);
            let token = authority.initialize_empty().await?;
            assert_eq!(token.revision(), 0);
            let counts = backend.counts.snapshot();
            assert_eq!(counts[..5], [0, 0, 0, 0, 1]);
            let before = storage.get_raw(HEAD).await?;
            assert!(matches!(
                authority.initialize_empty().await,
                Err(Error::Conflict)
            ));
            assert_eq!(storage.get_raw(HEAD).await?, before);
            let reopened = Authority::with_head_codec(storage, framed);
            assert_eq!(reopened.verify_current_root().await?.nodes_authenticated, 1);
            let (value, work) = reopened.get_at(&token, "missing").await?;
            assert_eq!(value, None);
            assert_eq!(work.range_reads, 0, "empty root is inline");
            let mut txn = reopened.begin_points().await?;
            txn.put("key", b"value".to_vec()).await?;
            let (next, work) = txn.publish().await?;
            assert_eq!(next.revision(), 1);
            assert_eq!(work.put_attempts, 1);
            assert_eq!(reopened.get_at(&token, "key").await?.0, None);
            assert_eq!(
                reopened.get_at(&next, "key").await?.0,
                Some(b"value".to_vec())
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn root_verification_rejects_corrupt_empty_inline_page() -> Result<()> {
        for framed in [false, true] {
            let backend = Arc::new(cache_test_support::Backend::default());
            let storage = backend.storage("corrupt-empty");
            let authority = Authority::with_head_codec(storage.clone(), framed);
            authority.initialize_empty().await?;
            let mut head = authority.pin().await?.head;
            head.inline.insert(
                head.current.state.digest.clone(),
                byte_string::encode(b"corrupt"),
            );
            storage
                .put_raw(
                    HEAD,
                    authority.head_bytes(&head)?,
                    arco_core::WritePrecondition::None,
                )
                .await?;
            assert!(authority.verify_current_root().await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn shared_budget_evicts_pages_and_directories_and_cold_reads_recover() -> Result<()> {
        let storage = Arc::new(cache_test_support::Backend::default()).storage("cache");
        let authority = Authority::new(storage);
        authority.initialize_fixture("catalog", 100).await?;
        let created = authority.create_schema("catalog", "new", "request").await?;
        authority.pack().await?;
        authority.checkpoint().await?;
        {
            let mut cache = authority
                .context
                .cache
                .lock()
                .map_err(|_| invalid("cache lock"))?;
            assert!(!cache.nodes.is_empty() && !cache.indexes.is_empty());
            assert!(!cache.checkpoints.is_empty());
            let charged = cache.bytes;
            assert!(!cache.reserve(CACHE_BYTES + 1));
            assert_eq!(cache.bytes, charged);
            assert!(cache.reserve(CACHE_BYTES));
            assert!(
                cache.nodes.is_empty() && cache.indexes.is_empty() && cache.checkpoints.is_empty()
            );
            assert_eq!(cache.bytes, CACHE_BYTES);
        }
        let (value, work) = authority
            .get_at(&created.token, "schema/name/catalog/new")
            .await?;
        assert_eq!(value.as_deref(), Some(created.schema.id.as_bytes()));
        assert!(work.range_reads > 0);
        assert!(authority.cached_bytes()? <= CACHE_BYTES);
        Ok(())
    }
}
