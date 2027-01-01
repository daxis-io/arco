//! Indexed catalog and tenant identity state below one conditionally written HEAD per root.
//!
//! The stored format is `docs/spec/indexed-catalog-format-v1.md`. Each revision
//! has a catalog tree, which a restore can put back, and a records tree, which
//! never goes back. This crate does not authorize requests and deletes nothing.

mod cache;
mod capture;
mod fixture;
mod format;
mod maintain;
mod points;
mod publish;
mod read_token;
mod retention;
mod tree;
mod witness;

pub use cache::CacheStats;
pub use capture::{CapturedRevision, DependencyInventory, ObservedRead};
pub use fixture::{FIXTURE_ALLOCATION, Outcome, Prepared, Schema};
pub use format::{Allocation, PermissionCheckpoint, Permissions};
pub use points::{PointTxn, Successor};
pub use publish::{Attempt, Resolution};
pub use read_token::{ClockEvidence, ReadClaims, TokenKeys};
pub use retention::{Refusal, RetentionPlan};

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arco_core::storage::ObjectMeta;
use arco_core::{AuthorityRoot, RootStorage, ScopedAuthorityStore, ScopedStorage};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use cache::{Cache, Item};
use format::{
    CheckpointPage, Head, MAX_HEAD, MAX_WHOLE_BYTES, Node, PackIndex, PackRef, Pages, Pointer, Ref,
    Root, SMALL_PACK,
};
use witness::Witness;

/// Scope-relative path of the selection object.
pub const HEAD: &str = format::HEAD_PATH;
/// Incarnation that the first HEAD of every allocation has.
pub const FIRST_INCARNATION: u64 = 1;

/// Default time for which a superseded revision stays readable: 30 days.
const RETENTION_MS: u64 = 2_592_000_000;
const READ_BUDGET: &str = "selected read budget";
const MAX_LOOKUP_KEYS: usize = 32;

/// A failed operation. No failure is ever reported as a success.
#[derive(Debug)]
pub enum Error {
    /// Storage error. On a commit it happened before the HEAD write.
    Storage(arco_core::Error),
    /// JSON decoding or encoding error.
    Json(serde_json::Error),
    /// Malformed or unauthenticated input.
    Invalid(&'static str),
    /// Correct bytes of a version, mode or type that this build does not know.
    Unsupported(&'static str),
    /// The command can never be stored. A retry does not help.
    Limit(&'static str),
    /// The command needs a cell that an earlier command of this revision wrote, or
    /// the revision is full. It has not failed: stage it again in the next revision.
    NextRevision,
    /// HEAD, a capture or a token names another allocation than the caller expects.
    OtherAllocation,
    /// The revision is older than the retained history.
    Expired,
    /// HEAD changed while a write was prepared, so the write did not happen.
    Conflict,
    /// The outcome of a HEAD write is not known, or could not be proved.
    Ambiguous,
    /// A bounded resource needs maintenance before a retry.
    Backpressure(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "storage: {e}"),
            Self::Json(e) => write!(f, "encoding: {e}"),
            Self::Invalid(e) => write!(f, "invalid: {e}"),
            Self::Unsupported(e) => write!(f, "unsupported: {e}"),
            Self::Limit(e) => write!(f, "limit: {e}"),
            Self::NextRevision => f.write_str("the command belongs in the next revision"),
            Self::OtherAllocation => f.write_str("the root belongs to another allocation"),
            Self::Expired => f.write_str("the revision is no longer retained"),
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
fn invalid(message: &'static str) -> Error {
    Error::Invalid(message)
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
}
/// A name that no other attempt uses.
fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}
fn now_ms() -> Result<i64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|time| i64::try_from(time.as_millis()).ok())
        .ok_or_else(|| invalid("system clock"))
}

/// What a digest stored in a row covers. The engine never reads such a digest.
#[derive(Clone, Copy, Debug)]
pub enum RecordDigest {
    /// The bytes of a principal, for the key of a receipt.
    Principal,
    /// Length-framed issuer, claim name and subject of a tenant identity.
    Subject,
    /// One request without its idempotency key.
    Request,
    /// The identity of one keyed operation.
    Operation,
}

const CATALOG: usize = 0;
const RECORDS: usize = 1;
/// Catalog families keep their `kv/` keys. Every other family is a record.
fn tree_of(key: &str) -> usize {
    if key.starts_with("kv/") {
        CATALOG
    } else {
        RECORDS
    }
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
    /// Pages hashed for a write: staged ones, also superseded ones, and all pages
    /// copied into a pack.
    pub nodes_hashed: u64,
    /// Encoded candidate page bytes hashed.
    pub bytes_hashed: u64,
    /// Entries examined inside selected leaves.
    pub rows_examined: u64,
    /// Page hits in this authority's bounded cache.
    pub cache_hits: u64,
}

impl Work {
    /// Counts pages that were hashed again before they went into a new pack.
    fn count_hashed(&mut self, pages: &Pages) {
        self.nodes_hashed += pages.len() as u64;
        self.bytes_hashed += pages.values().map(|page| page.len() as u64).sum::<u64>();
    }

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

/// Exact revision identity, which every use checks against selected history.
///
/// This is an internal value. Clients get the signed form of [`Authority::issue_read_token`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Token {
    scope: String,
    root: Root,
}
impl Token {
    /// Stable commit identity, independent of the stored state and its place.
    pub fn logical_id(&self) -> &str {
        &self.root.commit_id
    }
    /// Logical revision. Maintenance does not advance it.
    pub fn revision(&self) -> u64 {
        self.root.revision
    }
    /// Digests of the catalog tree and the records tree.
    pub fn tree_digests(&self) -> [&str; 2] {
        self.root.trees().map(|tree| tree.digest.as_str())
    }
    /// Writer time in Unix milliseconds. It never decreases between revisions.
    pub fn committed_at_ms(&self) -> i64 {
        self.root.committed_at_ms
    }
    fn tree(&self, key: &str) -> &Ref {
        self.root.trees()[tree_of(key)]
    }
}

/// Ordered range result. `complete` proves exhaustion of the requested interval.
pub struct Scan {
    /// Entries in ascending key order.
    pub entries: Vec<(String, Vec<u8>)>,
    /// False means that the row limit or the read budget ended the scan.
    pub complete: bool,
    /// Work including the authority pin and selected pages.
    pub work: Work,
}

struct Context {
    storage: RootStorage,
    store: ScopedAuthorityStore,
    scope: String,
    allocation: Allocation,
    cache: Mutex<Cache>,
    witness: Arc<Witness>,
}

/// One indexed root with its own bounded cache of immutable data.
#[derive(Clone)]
pub struct Authority {
    context: Arc<Context>,
    /// Without keys every read token is refused.
    token_keys: Option<Arc<TokenKeys>>,
}

/// Immutable reads that one operation may make. HEAD reads are not included.
#[derive(Clone, Copy)]
struct Budget {
    reads: u64,
    bytes: u64,
}
const POINT_BUDGET: Budget = Budget {
    reads: 1_024,
    bytes: 58_720_256,
};
/// The right edge of the checkpoint: a leaf and three branches.
const CHECKPOINT_BUDGET: Budget = Budget {
    reads: 4,
    bytes: 128_742,
};
/// Choosing two of up to 16 packs: small ones whole, and else only their indexes.
const CHOICE_BUDGET: Budget = Budget {
    reads: 16,
    bytes: 4_718_592,
};
/// The two chosen packs, each of any allowed size. Only their union has to fit.
const INPUT_BUDGET: Budget = Budget {
    reads: 2,
    bytes: 8_388_608,
};
const RANGE_BUDGET: Budget = Budget {
    reads: 256,
    bytes: 16_777_216,
};

/// What an operation needs from a pack besides its index.
#[derive(Clone, Copy)]
enum Need {
    Root,
    Pages,
}

#[derive(Clone, Copy)]
enum RootCheck {
    All,
    InlineOnly,
}

/// Only pages produced by this transaction's encoder. The node and its
/// complete reference stay together until exclusion, replacement or publish.
#[derive(Debug, PartialEq, Eq)]
struct StagedPage {
    reference: Ref,
    node: Arc<Node>,
    bytes: Bytes,
}

type StagedPages = BTreeMap<String, Arc<StagedPage>>;

/// One pinned HEAD with everything an operation reads or stages below it.
struct Session {
    read_paths: Option<BTreeSet<String>>,
    immutable_reads: Option<ScopedAuthorityStore>,
    // Logical dependency, independent of immutable cache hits and per-command resets.
    used_pack: bool,
    head: Head,
    version: String,
    /// Revision being staged, whose pages are in `pending`.
    staging: Option<u64>,
    pending: StagedPages,
    /// Checked indexes by their complete reference. A digest alone does not say
    /// which object or which revisions a reference selects.
    indexes: BTreeMap<PackRef, Arc<PackIndex>>,
    /// Pages of the packs that this operation read whole.
    packs: BTreeMap<PackRef, Pages>,
    whole_bytes: u64,
    /// Pages this operation used. The shared cache may drop them before it ends.
    kept: Option<BTreeMap<String, Item>>,
    budget: Budget,
    work: Work,
}

impl Session {
    fn new(head: Head, version: String, work: Work) -> Self {
        Self {
            read_paths: None,
            immutable_reads: None,
            used_pack: false,
            head,
            version,
            staging: None,
            pending: StagedPages::new(),
            indexes: BTreeMap::new(),
            packs: BTreeMap::new(),
            whole_bytes: 0,
            kept: None,
            budget: POINT_BUDGET,
            work,
        }
    }

    /// Makes this operation read each page at most once. Only for operations with a
    /// bounded number of keys.
    fn keep_pages(&mut self) {
        self.kept.get_or_insert_default();
    }

    /// Gives the next command its own budget and forgets what the last one read.
    fn next_command(&mut self) {
        self.budget = POINT_BUDGET;
        self.forget_reads();
    }

    fn forget_reads(&mut self) {
        self.indexes.clear();
        self.forget_packs();
        if let Some(kept) = &mut self.kept {
            kept.clear();
        }
    }

    /// A repeated digest in HEAD does not relocate a packed page.
    fn inline(&self, page: &Ref) -> bool {
        self.head
            .metadata
            .recent
            .first()
            .is_some_and(|first| page.revision >= first.revision)
    }

    fn forget_packs(&mut self) {
        self.packs.clear();
        self.whole_bytes = 0;
    }

    fn keep(&mut self, digest: &str, item: &Item) {
        if let Some(kept) = &mut self.kept {
            kept.insert(digest.to_owned(), item.clone());
        }
    }
}

/// The permission position that a checked HEAD of the root `scope` names.
///
/// For a check that has no [`Allocation`] to expect. It proves nothing about the
/// entries of the ledger and gives no authority to read or publish.
///
/// # Errors
/// Refuses bytes that are not a valid HEAD of this scope.
pub fn head_permissions(scope: &str, bytes: &Bytes) -> Result<Option<Permissions>> {
    Ok(Head::decode(scope, bytes)?.metadata.permissions)
}

/// The largest HEAD that [`head_permissions`] accepts.
pub const MAX_HEAD_BYTES: usize = MAX_HEAD;

/// One bounded HEAD snapshot and the place of its current root pages.
pub struct VerifiedHeadSnapshot {
    /// Original HEAD bytes.
    pub bytes: Bytes,
    /// Metadata bound to the same bytes by the storage backend.
    pub meta: ObjectMeta,
    /// Whether both root pages are inside these HEAD bytes.
    pub root_inline: bool,
}

impl Authority {
    /// Binds one workspace, metastore or tenant identity root. No global cache exists.
    ///
    /// `allocation` is the identity that the caller expects. A HEAD, capture or
    /// token of another one is refused with [`Error::OtherAllocation`].
    pub fn new(storage: impl Into<RootStorage>, allocation: Allocation) -> Self {
        Self::bind(storage.into(), allocation, Arc::default())
    }

    fn bind(storage: RootStorage, allocation: Allocation, witness: Arc<Witness>) -> Self {
        let scope = storage.scope().prefix();
        Self {
            context: Arc::new(Context {
                store: ScopedAuthorityStore::new(storage.clone()),
                storage,
                scope,
                allocation,
                cache: Mutex::default(),
                witness,
            }),
            token_keys: None,
        }
    }

    /// Supplies the read-token keys of this server. There is no default key.
    pub fn with_token_keys(mut self, keys: Option<TokenKeys>) -> Self {
        self.token_keys = keys.map(Arc::new);
        self
    }

    /// The same root as a new server sees it: nothing cached and no HEAD seen.
    fn cold(&self) -> Self {
        Self {
            token_keys: self.token_keys.clone(),
            ..Self::new(self.context.storage.clone(), self.context.allocation)
        }
    }

    fn scope(&self) -> &str {
        &self.context.scope
    }

    fn is_identity(&self) -> bool {
        matches!(
            self.context.storage.scope().root(),
            AuthorityRoot::TenantIdentity
        )
    }

    /// The digest of a value that a row stores, bound to this root's scope.
    #[must_use]
    pub fn record_digest(&self, kind: RecordDigest, bytes: &[u8]) -> String {
        let domain = match kind {
            RecordDigest::Principal => "principal",
            RecordDigest::Subject => "subject",
            RecordDigest::Request => "request",
            RecordDigest::Operation => "operation",
        };
        format::digest(self.scope(), domain, bytes)
    }

    /// Checks backend identity, prefix and scope before sharing gate evidence.
    pub fn matches_storage(&self, storage: &ScopedStorage) -> bool {
        self.context
            .storage
            .as_legacy_scoped()
            .is_some_and(|root| root.same_root(storage))
    }

    /// Checks the physical binding of any root, including a tenant identity.
    pub fn matches_root(&self, storage: &RootStorage) -> bool {
        self.context.storage.same_root(storage)
    }

    /// Reads a fresh selection and authenticates its root pages.
    /// This does not check every descendant or retained revision.
    pub async fn verify_current_root(&self) -> Result<Work> {
        self.verify_head_snapshot(MAX_HEAD, RootCheck::All)
            .await
            .map(|(_, work)| work)
    }

    /// Returns the original bounded HEAD bytes and version after verifying their roots.
    /// A later mutation must still compare against this exact version.
    pub async fn verified_head_snapshot(&self, max_bytes: usize) -> Result<(Bytes, ObjectMeta)> {
        let head = self.verified_head_with_root_location(max_bytes).await?;
        Ok((head.bytes, head.meta))
    }

    /// Verifies HEAD and reports whether its root pages are inside the snapshot.
    /// Use an empty page cache on every check so a missing pack is visible.
    /// Keep this binding's witness even if the new physical read fails or is
    /// cancelled before the caller receives the snapshot.
    pub async fn verified_head_with_root_location(
        &self,
        max_bytes: usize,
    ) -> Result<VerifiedHeadSnapshot> {
        self.fresh_reader()
            .verify_head_snapshot(max_bytes, RootCheck::All)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    /// Pins a fresh tenant identity HEAD for a read, checking inline bytes and
    /// allowing already authenticated content to satisfy packed root reads.
    /// This proves the selected content, not continued physical availability.
    /// Use [`Self::verified_head_with_root_location`] for physical verification
    /// at startup and before mutation.
    pub async fn verified_identity_head_with_root_location(
        &self,
        max_bytes: usize,
    ) -> Result<VerifiedHeadSnapshot> {
        if !self.is_identity() {
            return Err(Error::Unsupported("tenant identity read on catalog root"));
        }
        self.verify_head_snapshot(max_bytes, RootCheck::All)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    /// Witnesses HEAD and authenticates the root pages carried inline. This
    /// lets a metastore-level refusal precede access to packed tree data.
    /// History proofs required by the rollback witness still run. If
    /// `root_inline` is false the caller must authenticate the packed roots
    /// before using the trees, for example via [`PointTxn::verify_pinned_roots`].
    pub async fn witnessed_head_with_root_location(
        &self,
        max_bytes: usize,
    ) -> Result<VerifiedHeadSnapshot> {
        self.fresh_reader()
            .verify_head_snapshot(max_bytes, RootCheck::InlineOnly)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    /// Discard cache evidence but preserve rollback evidence.
    fn fresh_reader(&self) -> Self {
        Self::bind(
            self.context.storage.clone(),
            self.context.allocation,
            Arc::clone(&self.context.witness),
        )
    }

    async fn verify_head_snapshot(
        &self,
        max_bytes: usize,
        check: RootCheck,
    ) -> Result<(VerifiedHeadSnapshot, Work)> {
        let (bytes, meta, mut session) = self.pin_snapshot(max_bytes).await?;
        let root_inline = self.verify_roots(&mut session, check).await?;
        Ok((
            VerifiedHeadSnapshot {
                bytes,
                meta,
                root_inline,
            },
            session.work,
        ))
    }

    /// Authenticates the requested roots at this selection and reports their location.
    async fn verify_roots(&self, session: &mut Session, check: RootCheck) -> Result<bool> {
        let root = session.head.metadata.current.clone();
        let mut root_inline = true;
        for tree in root.trees() {
            if !session.inline(tree) {
                root_inline = false;
                if matches!(check, RootCheck::InlineOnly) {
                    continue;
                }
            }
            self.page_with_location(tree, session, true).await?;
        }
        Ok(root_inline)
    }

    /// Checks the format, scope and allocation of HEAD bytes that are not stored yet.
    /// This makes no storage request.
    pub fn check_proposed_head(&self, bytes: &Bytes) -> Result<()> {
        self.open_head(bytes).map(|_| ())
    }

    /// Pins a fresh selection and returns its version and the packs that HEAD lists.
    /// Older packs are in the checkpoint. Pack bytes are checked when they are read.
    pub async fn selected_pack_paths(&self) -> Result<(String, Vec<String>)> {
        let selected = self.pin().await?;
        Ok((
            selected.version,
            selected
                .head
                .metadata
                .packs
                .iter()
                .map(|pack| format::pack_path(&pack.object))
                .collect(),
        ))
    }

    /// Every reader, writer and maintenance step opens HEAD here.
    async fn pin(&self) -> Result<Session> {
        let (_, _, session) = self.pin_snapshot(MAX_HEAD).await?;
        Ok(session)
    }

    /// Reads HEAD and refuses one that goes back behind anything this process saw.
    /// A reply that a newer one overtook is read once more.
    async fn pin_snapshot(&self, max_bytes: usize) -> Result<(Bytes, ObjectMeta, Session)> {
        let mut overtaken = None;
        loop {
            let (bytes, meta) = self.read_head_snapshot(max_bytes).await?;
            let mut session = self.head_session(&bytes, meta.version.clone())?;
            if let Some(work) = &overtaken {
                session.work.add(work);
            }
            if self.witnessed(&mut session).await? {
                return Ok((bytes, meta, session));
            }
            if overtaken.replace(session.work).is_some() {
                return Err(invalid("HEAD is older than one seen before"));
            }
        }
    }

    async fn read_head_snapshot(&self, max_bytes: usize) -> Result<(Bytes, ObjectMeta)> {
        let limit = max_bytes.min(MAX_HEAD);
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

    /// Decodes a stored or captured HEAD and refuses one of another allocation.
    /// No other code turns HEAD bytes into a selection.
    fn open_head(&self, bytes: &Bytes) -> Result<Head> {
        let head = Head::decode(self.scope(), bytes)?;
        let meta = &head.metadata;
        if meta.allocation != self.context.allocation {
            return Err(Error::OtherAllocation);
        }
        if self.is_identity() {
            if meta.restore_generation != 0
                || meta.permissions.is_some()
                || meta.permission_checkpoint.is_some()
                || meta.history.oldest != 0
            {
                return Err(invalid("tenant identity HEAD"));
            }
            for root in meta.recent.iter().chain([&meta.current]) {
                Self::check_identity_root(root)?;
            }
        }
        Ok(head)
    }

    /// Tenant identity starts empty and writes only the non-restorable records tree.
    fn check_identity_root(root: &Root) -> Result<()> {
        if root.catalog.revision != 0
            || root.catalog.count != 0
            || (root.revision == 0 && root.records.count != 0)
        {
            return Err(invalid("tenant identity root"));
        }
        Ok(())
    }

    /// The common format allows a trimmed prefix. Identity must keep every
    /// root, including when packing history together for maintenance.
    fn check_pack_roots(&self, index: &PackIndex) -> Result<()> {
        if self.is_identity() {
            // The decoder already verified contiguity and the end of the range.
            if index.roots.first().map(|root| root.revision) != Some(index.first) {
                return Err(invalid("trimmed tenant identity pack"));
            }
            for root in &index.roots {
                Self::check_identity_root(root)?;
            }
        }
        Ok(())
    }

    fn head_session(&self, bytes: &Bytes, version: String) -> Result<Session> {
        Ok(Session::new(
            self.open_head(bytes)?,
            version,
            Work {
                head_reads: 1,
                bytes_read: bytes.len() as u64,
                ..Work::default()
            },
        ))
    }

    /// Reads a pack or checkpoint object that checked history selects. If it is
    /// missing, history is damaged. That must never look like an absent record.
    async fn range(&self, path: &str, range: Range<u64>, session: &mut Session) -> Result<Bytes> {
        let length = range.end - range.start;
        let (Some(reads), Some(bytes)) = (
            session.budget.reads.checked_sub(1),
            session.budget.bytes.checked_sub(length),
        ) else {
            return Err(Error::Backpressure(READ_BUDGET));
        };
        session.budget = Budget { reads, bytes };
        session.work.range_reads += 1;
        let store = session
            .immutable_reads
            .as_ref()
            .unwrap_or(&self.context.store);
        let bytes = match store.get_range(path, range).await {
            Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
                return Err(invalid("a selected object is missing"));
            }
            reply => reply?,
        };
        if let Some(paths) = &mut session.read_paths {
            paths.insert(path.to_owned());
        }
        session.work.bytes_read += bytes.len() as u64;
        if bytes.len() as u64 != length {
            return Err(invalid("short object"));
        }
        Ok(bytes)
    }

    fn cached(&self, digest: &str) -> Result<Option<Item>> {
        let mut cache = self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?;
        Ok(cache.get(digest))
    }

    /// Looks in this operation first and in the shared cache second.
    fn known(&self, digest: &str, session: &Session) -> Result<Option<Item>> {
        match session.kept.as_ref().and_then(|kept| kept.get(digest)) {
            Some(item) => Ok(Some(item.clone())),
            None => self.cached(digest),
        }
    }

    /// Never fails: it also runs after a write whose success must be reported.
    fn remember(&self, digest: &str, bytes: u64, item: Item) {
        if let Ok(mut cache) = self.context.cache.lock() {
            cache.insert(digest, bytes as usize, item);
        }
    }

    /// A cached index serves only the reference it was checked for. Any other
    /// reference to the same index is read and checked itself.
    async fn pack_index(
        &self,
        pack: &PackRef,
        need: Need,
        session: &mut Session,
    ) -> Result<Arc<PackIndex>> {
        if let Some(index) = session.indexes.get(pack) {
            return Ok(index.clone());
        }
        let index = if let Some(Item::Index(owner, index)) = self.cached(&pack.index_digest)?
            && owner == *pack
        {
            index
        } else if matches!(need, Need::Pages)
            && pack.bytes <= SMALL_PACK
            && session.whole_bytes + pack.bytes <= MAX_WHOLE_BYTES
        {
            session.whole_bytes += pack.bytes;
            return self.whole_pack(pack, session).await;
        } else {
            let path = format::pack_path(&pack.object);
            let bytes = self.range(&path, 0..pack.index_bytes, session).await?;
            let index = Arc::new(format::decode_pack_index(self.scope(), pack, &bytes)?);
            self.check_pack_roots(&index)?;
            self.remember(
                &pack.index_digest,
                pack.index_bytes,
                Item::Index(pack.clone(), index.clone()),
            );
            index
        };
        session.indexes.insert(pack.clone(), index.clone());
        Ok(index)
    }

    /// Reads a pack in one request. This operation then has all of its pages.
    async fn whole_pack(&self, pack: &PackRef, session: &mut Session) -> Result<Arc<PackIndex>> {
        let path = format::pack_path(&pack.object);
        let bytes = self.range(&path, 0..pack.bytes, session).await?;
        let (index, pages) = format::decode_pack(self.scope(), pack, &bytes)?;
        self.check_pack_roots(&index)?;
        let index = Arc::new(index);
        self.remember(
            &pack.index_digest,
            pack.index_bytes,
            Item::Index(pack.clone(), index.clone()),
        );
        session.packs.insert(pack.clone(), pages);
        session.indexes.insert(pack.clone(), index.clone());
        Ok(index)
    }

    /// Bytes of one page, still to be checked against its reference.
    async fn packed_page(
        &self,
        pack: &PackRef,
        digest: &str,
        session: &mut Session,
    ) -> Result<Bytes> {
        let index = self.pack_index(pack, Need::Pages, session).await?;
        let range = index
            .range(pack, digest)
            .ok_or_else(|| invalid("page is missing from its pack"))?;
        let held = session.packs.get(pack);
        match held.and_then(|pages| pages.get(digest)) {
            Some(bytes) => Ok(bytes.clone()),
            None => {
                let path = format::pack_path(&pack.object);
                self.range(&path, range, session).await
            }
        }
    }

    async fn checkpoint_page(
        &self,
        pointer: &Pointer,
        session: &mut Session,
    ) -> Result<Arc<CheckpointPage>> {
        if let Some(item) = self.known(&pointer.digest, session)?
            && let Item::Checkpoint(owner, page) = &item
        {
            if !owner.same_page(pointer) {
                return Err(invalid("checkpoint page differs from its pointer"));
            }
            session.work.cache_hits += 1;
            session.keep(&pointer.digest, &item);
            return Ok(page.clone());
        }
        let bytes = self
            .range(
                &format::checkpoint_path(&pointer.object),
                pointer.offset..pointer.offset + pointer.bytes,
                session,
            )
            .await?;
        let page = Arc::new(format::decode_checkpoint_page(
            self.scope(),
            pointer,
            &bytes,
        )?);
        session.work.nodes_authenticated += 1;
        let item = Item::Checkpoint(pointer.clone(), page.clone());
        session.keep(&pointer.digest, &item);
        self.remember(&pointer.digest, pointer.bytes, item);
        Ok(page)
    }

    /// The only pack that covers a revision older than the recent roots.
    async fn pack_for(&self, revision: u64, session: &mut Session) -> Result<PackRef> {
        session.used_pack = true;
        let covers = |first: u64, last: u64| (first..=last).contains(&revision);
        if let Some(pack) = session
            .head
            .metadata
            .packs
            .iter()
            .find(|pack| covers(pack.first, pack.last))
        {
            return Ok(pack.clone());
        }
        let mut next = session.head.metadata.checkpoint.clone();
        while let Some(pointer) = next.filter(|pointer| covers(pointer.first, pointer.last)) {
            match self.checkpoint_page(&pointer, session).await?.as_ref() {
                CheckpointPage::Leaf(packs) => {
                    return packs
                        .iter()
                        .find(|pack| covers(pack.first, pack.last))
                        .cloned()
                        .ok_or_else(|| invalid("checkpoint coverage"));
                }
                CheckpointPage::Branch(children) => {
                    next = children
                        .iter()
                        .find(|child| covers(child.first, child.last))
                        .cloned();
                }
            }
        }
        Err(invalid("revision is not covered"))
    }

    /// Finds a page by its creating revision first and its digest second.
    async fn page(&self, page: &Ref, session: &mut Session) -> Result<Arc<Node>> {
        let inventory = session.read_paths.is_some();
        self.page_with_location(page, session, inventory).await
    }

    async fn page_with_location(
        &self,
        page: &Ref,
        session: &mut Session,
        exact_location: bool,
    ) -> Result<Arc<Node>> {
        if session.staging == Some(page.revision) {
            return Ok(session.staged_page(page)?.node.clone());
        }
        let inline = session.inline(page);
        session.used_pack |= !inline;
        // Identity read pins may use this authority's warm cache for packed
        // pages. Always check bytes carried in the fresh HEAD itself.
        let verify_inline = exact_location && self.is_identity() && inline;
        if !verify_inline
            && let Some(item) = self.known(&page.digest, session)?
            && let Item::Page(owner, node) = &item
        {
            if !format::same_page(owner, node, page) {
                return Err(invalid("page differs from its reference"));
            }
            // Inventories and root checks need the selected copy, even if
            // another revision stored an equal page somewhere else.
            if !exact_location || owner.revision == page.revision {
                session.work.cache_hits += 1;
                session.keep(&page.digest, &item);
                return Ok(node.clone());
            }
        }
        let bytes = if inline {
            session
                .head
                .pages()
                .get(&page.digest)
                .cloned()
                .ok_or_else(|| invalid("page is missing from HEAD"))?
        } else {
            let pack = self.pack_for(page.revision, session).await?;
            self.packed_page(&pack, &page.digest, session).await?
        };
        let node = Arc::new(format::decode_page(self.scope(), page, &bytes)?);
        session.work.nodes_authenticated += 1;
        let item = Item::Page(page.clone(), node.clone());
        session.keep(&page.digest, &item);
        self.remember(&page.digest, page.bytes, item);
        Ok(node)
    }

    /// Absence is concluded only from checked pages: the root is always read, and
    /// the bounds of any other page come from its checked parent.
    async fn cell(
        &self,
        tree: &Ref,
        key: &str,
        session: &mut Session,
    ) -> Result<Option<format::Cell>> {
        let mut page = tree.clone();
        loop {
            let node = self.page(&page, session).await?;
            match node.as_ref() {
                Node::Leaf(cells) => {
                    session.work.rows_examined += cells.len() as u64;
                    return Ok(cells
                        .binary_search_by(|(candidate, _)| candidate.as_str().cmp(key))
                        .ok()
                        .map(|at| cells[at].1.clone()));
                }
                Node::Branch(children) => {
                    page = children[tree::child_for(children, key)].clone();
                    if key < page.first.as_str() || key > page.last.as_str() {
                        return Ok(None);
                    }
                }
            }
        }
    }

    async fn value(&self, tree: &Ref, key: &str, session: &mut Session) -> Result<Option<Vec<u8>>> {
        self.cell(tree, key, session).await?.map(inline).transpose()
    }

    /// `need` says whether the operation reads pages of the revision afterwards.
    async fn root_at(&self, revision: u64, need: Need, session: &mut Session) -> Result<Root> {
        let head = &session.head.metadata;
        if revision < head.history.oldest {
            return Err(Error::Expired);
        }
        if let Some(root) = head.recent.iter().find(|root| root.revision == revision) {
            return Ok(root.clone());
        }
        if revision > head.current.revision {
            return Err(invalid("revision is not published"));
        }
        let pack = self.pack_for(revision, session).await?;
        let index = self.pack_index(&pack, need, session).await?;
        index
            .root(revision)
            .cloned()
            .ok_or_else(|| invalid("a readable root is missing"))
    }

    async fn check_token(&self, token: &Token, session: &mut Session) -> Result<()> {
        if token.scope != self.context.scope {
            return Err(invalid("token scope"));
        }
        let root = self
            .root_at(token.root.revision, Need::Pages, session)
            .await?;
        if root != token.root {
            return Err(invalid("revision not selected"));
        }
        Ok(())
    }

    fn token(&self, root: Root) -> Token {
        Token {
            scope: self.context.scope.clone(),
            root,
        }
    }

    /// Resolves one key at an authenticated exact revision without replay.
    pub async fn get_at(&self, token: &Token, key: &str) -> Result<(Option<Vec<u8>>, Work)> {
        let (mut values, work) = self.get_many_at(token, &[key]).await?;
        Ok((values.pop().flatten(), work))
    }

    /// Resolves 1..=32 keys in input order against one authenticated exact revision.
    ///
    /// One pinned selection serves all keys. Failure returns no partial result.
    /// This neither protects a retained root nor authorizes the read.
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
        check_keys(keys)?;
        if token.scope != self.context.scope {
            return Err(invalid("token scope"));
        }
        let mut session = self.pin().await?;
        session.keep_pages();
        self.check_token(token, &mut session).await?;
        let is_current = session.head.metadata.current == token.root;
        check(is_current)?;
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            values.push(self.value(token.tree(key), key, &mut session).await?);
        }
        check(is_current)?;
        Ok((values, session.work))
    }

    /// Reads `page` first. Only the bounds inside a checked page can skip a child.
    async fn scan_page(
        &self,
        page: &Ref,
        (start, end): (&str, &str),
        limit: usize,
        out: &mut Vec<(String, Vec<u8>)>,
        session: &mut Session,
    ) -> Result<bool> {
        let node = match self.page(page, session).await {
            Err(Error::Backpressure(READ_BUDGET)) if !out.is_empty() => return Ok(false),
            node => node?,
        };
        match node.as_ref() {
            Node::Leaf(cells) => {
                session.work.rows_examined += cells.len() as u64;
                for (key, cell) in cells {
                    if key.as_str() >= start && key.as_str() < end {
                        if out.len() == limit {
                            return Ok(false);
                        }
                        out.push((key.clone(), inline(cell.clone())?));
                    }
                }
            }
            Node::Branch(children) => {
                for child in children {
                    if child.last.as_str() < start || child.first.as_str() >= end {
                        continue;
                    }
                    if out.len() == limit {
                        return Ok(false);
                    }
                    if !Box::pin(self.scan_page(child, (start, end), limit, out, session)).await? {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Reads up to 128 rows of a half-open interval that lies in one tree.
    /// A scan that meets its read budget returns the rows so far as incomplete.
    pub async fn scan_at(
        &self,
        token: &Token,
        start: &str,
        end: &str,
        limit: usize,
    ) -> Result<Scan> {
        // Keys with the prefix `kv/` are exactly those from `kv/` up to `kv0`.
        let one_tree = if tree_of(start) == CATALOG {
            end <= "kv0"
        } else {
            start >= "kv0" || end <= "kv/"
        };
        if !format::is_key(start) || !format::is_key(end) || !(1..=128).contains(&limit) {
            return Err(invalid("range key or row limit"));
        }
        if start < end && !one_tree {
            return Err(invalid("range crosses both trees"));
        }
        let mut session = self.pin().await?;
        session.budget = RANGE_BUDGET;
        self.check_token(token, &mut session).await?;
        let mut entries = Vec::new();
        let complete = start >= end
            || self
                .scan_page(
                    token.tree(start),
                    (start, end),
                    limit,
                    &mut entries,
                    &mut session,
                )
                .await?;
        Ok(Scan {
            entries,
            complete,
            work: session.work,
        })
    }

    /// Observes cache pressure without changing recency, authority or freshness.
    pub fn cache_stats(&self) -> Result<CacheStats> {
        Ok(self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?
            .stats())
    }

    /// Encoded bytes and overhead charged to this cache, which is not process memory.
    pub fn cached_bytes(&self) -> Result<usize> {
        Ok(self.cache_stats()?.charged_bytes)
    }
}

fn check_keys(keys: &[&str]) -> Result<()> {
    if keys.is_empty() || keys.len() > MAX_LOOKUP_KEYS {
        return Err(invalid("lookup key count"));
    }
    if !keys.iter().all(|key| format::is_key(key)) {
        return Err(invalid("lookup key"));
    }
    Ok(())
}

/// Never returns a row without its large value as if it were complete.
fn inline(cell: format::Cell) -> Result<Vec<u8>> {
    if cell.object.is_some() {
        return Err(Error::Unsupported("large value"));
    }
    Ok(cell.value)
}

#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod test_support;

#[cfg(test)]
mod engine_tests;
