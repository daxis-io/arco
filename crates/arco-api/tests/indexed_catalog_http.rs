//! Indexed catalog create and get through the mounted HTTP router.
//!
//! Every case uses real provisioning, a ledger that `bootstrap_metastore`
//! wrote, signed tokens and the server's own configuration checks. Faults are
//! injected at checkpoint publication, the conditional write of HEAD and
//! its subsequent reads.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::BTreeMap;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use arco_api::config::{Config, IndexedCatalogConfig, Posture};
use arco_api::indexed_permissions::PermissionPublisher;
use arco_api::server::Server;
use arco_catalog::CatalogAuthorityBindings;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::bootstrap::BootstrapSpec;
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_catalog::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use arco_catalog::metastore::projections::ProjectionSet;
use arco_catalog::metastore::publish::{
    publish_metastore_projection_set, publish_storage_governance_projection,
};
use arco_catalog::storage_allocation::{
    ALLOCATION_RECORD, CatalogStorageProvisioner, IDENTITY_CLAIM,
};
use arco_catalog::storage_governance::managed_roots::revoke_managed_root;
use arco_catalog::tier1_writer::table_securable_delivery::deliver_selected_table_securables;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_indexed_state::{Allocation, Authority, FIRST_INCARNATION, Permissions};
use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tower::ServiceExt;
use uuid::Uuid;

#[path = "../../arco-indexed-state/tests/support/faults.rs"]
mod faults;
#[path = "indexed_catalog_http/ledger_repair.rs"]
mod ledger_repair;
#[path = "indexed_catalog_http/publication.rs"]
mod publication;
#[path = "indexed_catalog_http/tenant_identity.rs"]
mod tenant_identity;
#[path = "indexed_catalog_http/tenant_s3.rs"]
mod tenant_s3;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const ISSUER: &str = "https://issuer.example";
const AUDIENCE: &str = "arco";
const KEY: &str = "indexed-catalog-http-test-signing-key";
const ADMIN: &str = "admin";
const HEAD: &str = "/indexed/head";
const LATEST_WATERMARK: &str = "/ledger/metastore-latest/watermark.json";
const PERMISSION_CHECKPOINTS: &str = "/ledger/permission-checkpoints/v1/";

// ============================================================================
// Storage with counted requests and faults at the HEAD write
// ============================================================================

enum Fault {
    /// The write lands and its answer is lost.
    LostAnswer,
    /// The write does not land and the answer is an error.
    NotLanded,
    /// Waits for the test. The write does not land and the answer is an error.
    NotLandedAfter(Pause),
    /// Waits for the test, then writes.
    Delay(Pause),
    /// Writes, waits for the test, then delivers the successful answer.
    DelayedAnswer(Pause),
    /// Writes, waits for the test, then loses the answer.
    LostAnswerAfter(Pause),
    /// Writes, loses the answer, then holds the first recovery HEAD snapshot.
    LostAnswerPauseProof(Pause),
}

enum CheckpointFault {
    LostAnswer,
    CorruptAndLoseAnswer,
}

struct Pause {
    arrived: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl Pause {
    async fn wait(self) {
        self.arrived.send(()).unwrap();
        self.release.await.unwrap();
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    get: u32,
    get_with_meta: u32,
    get_range: u32,
    head: u32,
    put: u32,
    list: u32,
}

impl Counts {
    fn reads(self) -> u32 {
        self.get + self.get_with_meta
    }

    fn total(self) -> u32 {
        self.reads() + self.get_range + self.head + self.put + self.list
    }
}

/// The longest chain of requests that had to wait for each other. Backends that
/// serve one request share it.
#[derive(Default)]
struct Steps(Mutex<u32>);

impl Steps {
    /// Runs one request. Requests that start together see the same earlier ones.
    async fn run<T>(&self, request: impl Future<Output = T>) -> T {
        let step = *self.0.lock().unwrap() + 1;
        tokio::task::yield_now().await;
        let result = request.await;
        let mut longest = self.0.lock().unwrap();
        *longest = step.max(*longest);
        result
    }

    fn take(&self) -> u32 {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

#[derive(Default)]
struct Backend {
    inner: MemoryBackend,
    counts: Mutex<Counts>,
    fault: Mutex<Option<Fault>>,
    checkpoint_fault: Mutex<Option<CheckpointFault>>,
    checkpoint_reads: Mutex<Vec<(String, usize)>>,
    /// A pause in the first read after a request pinned HEAD.
    after_pin: Mutex<Option<Pause>>,
    after_head: Mutex<Option<Pause>>,
    after_identity_head: Mutex<Option<Pause>>,
    after_identity_binding: Mutex<Option<Pause>>,
    identity_heads: AtomicU32,
    put_bytes: std::sync::atomic::AtomicUsize,
    after_checkpoint: Mutex<Option<Pause>>,
    fail_next_head: AtomicBool,
    /// The next range read of the object with this path ending fails.
    fail_next_range: Mutex<Option<String>>,
    steps: Arc<Steps>,
    fail_readiness: AtomicBool,
    /// The answer to every metadata request for HEAD in place of the real one.
    probe_error: Mutex<Option<&'static str>>,
    /// Refuses the latest watermark, and from then on every metadata request for HEAD.
    refuse_watermark: AtomicBool,
}

impl Backend {
    fn count(&self, add: impl FnOnce(&mut Counts)) {
        add(&mut self.counts.lock().unwrap());
    }

    fn take_counts(&self) -> Counts {
        std::mem::take(&mut *self.counts.lock().unwrap())
    }

    fn take_checkpoint_read(&self) -> String {
        let mut reads = self.checkpoint_reads.lock().unwrap();
        assert_eq!(reads.len(), 1, "expected one bounded readback: {reads:?}");
        let (path, limit) = reads.pop().unwrap();
        drop(reads);
        assert!((1..=1_048_576).contains(&limit));
        path
    }

    fn arm(&self, fault: Fault) {
        *self.fault.lock().unwrap() = Some(fault);
    }

    fn arm_paused(
        &self,
        fault: impl FnOnce(Pause) -> Fault,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        self.arm(fault(Pause { arrived, release }));
        (reached, resume)
    }

    /// Pauses the next request that has pinned HEAD and loads its permissions.
    fn pause_after_pin(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        *self.after_pin.lock().unwrap() = Some(Pause { arrived, release });
        (reached, resume)
    }

    async fn after_read(&self, path: &str) {
        let pause = if path.ends_with("/manifests/format-capability-marker.json") {
            self.after_pin.lock().unwrap().take()
        } else if path.contains(PERMISSION_CHECKPOINTS) {
            self.after_checkpoint.lock().unwrap().take()
        } else if path.contains("/identity/")
            && (path.ends_with(IDENTITY_CLAIM) || path.ends_with(ALLOCATION_RECORD))
        {
            self.after_identity_binding.lock().unwrap().take()
        } else if path.ends_with("/identity/indexed/head") {
            self.identity_heads.fetch_add(1, Ordering::Relaxed);
            self.after_identity_head.lock().unwrap().take()
        } else if path.ends_with(HEAD) {
            self.after_head.lock().unwrap().take()
        } else {
            None
        };
        if let Some(pause) = pause {
            pause.wait().await;
        }
    }

    /// Every object below `prefix` with its bytes.
    async fn contents(&self, prefix: &str) -> BTreeMap<String, Bytes> {
        let mut contents = BTreeMap::new();
        for path in self.objects(prefix).await.into_keys() {
            let bytes = self.inner.get(&path).await.unwrap();
            contents.insert(path, bytes);
        }
        contents
    }

    /// Puts exactly these objects back below `prefix`.
    async fn put_back(&self, prefix: &str, contents: &BTreeMap<String, Bytes>) {
        for path in self.objects(prefix).await.into_keys() {
            self.inner.delete(&path).await.unwrap();
        }
        for (path, bytes) in contents {
            let put = self.inner.put(path, bytes.clone(), WritePrecondition::None);
            put.await.unwrap();
        }
    }

    /// Every stored object and its version.
    async fn objects(&self, prefix: &str) -> BTreeMap<String, String> {
        self.inner
            .list(prefix)
            .await
            .unwrap()
            .into_iter()
            .map(|meta| (meta.path.as_str().to_string(), meta.version))
            .collect()
    }
}

#[async_trait]
impl StorageBackend for Backend {
    fn has_non_reusable_version_cas(&self) -> bool {
        true
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        assert!(
            !path.contains(PERMISSION_CHECKPOINTS),
            "unbounded checkpoint GET"
        );
        self.count(|counts| counts.get += 1);
        let result = self.steps.run(self.inner.get(path)).await;
        self.after_read(path).await;
        result
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        self.count(|counts| counts.get_with_meta += 1);
        if path.contains(PERMISSION_CHECKPOINTS) {
            self.checkpoint_reads
                .lock()
                .unwrap()
                .push((path.to_owned(), max_bytes));
        }
        if path.ends_with(HEAD) && self.fail_next_head.swap(false, Ordering::Relaxed) {
            return Err(arco_core::Error::storage("injected: HEAD unavailable"));
        }
        let read = self.inner.get_bounded_with_meta(path, max_bytes);
        let result = self.steps.run(read).await;
        self.after_read(path).await;
        result
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.count(|counts| counts.get_range += 1);
        let unreadable = |end: &mut String| path.ends_with(end.as_str());
        let armed = self.fail_next_range.lock().unwrap().take_if(unreadable);
        if armed.is_some() {
            return Err(arco_core::Error::storage("injected: range unavailable"));
        }
        self.steps.run(self.inner.get_range(path, range)).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.count(|counts| counts.put += 1);
        self.put_bytes.fetch_add(data.len(), Ordering::Relaxed);
        if path.ends_with(LATEST_WATERMARK) && self.refuse_watermark.load(Ordering::Relaxed) {
            *self.probe_error.lock().unwrap() = Some("denied after the watermark");
            return Err(arco_core::Error::storage("injected: watermark refused"));
        }
        if path.contains(PERMISSION_CHECKPOINTS) {
            assert!(matches!(precondition, WritePrecondition::DoesNotExist));
            let fault = self.checkpoint_fault.lock().unwrap().take();
            if let Some(fault) = fault {
                let object = match fault {
                    CheckpointFault::LostAnswer => data,
                    CheckpointFault::CorruptAndLoseAnswer => changed_checkpoint(&data),
                };
                let result = self.inner.put(path, object, precondition).await?;
                assert!(matches!(result, WriteResult::Success { .. }));
                return Err(arco_core::Error::storage(
                    "injected: lost checkpoint answer",
                ));
            }
        }
        let fault = if path.ends_with(HEAD) {
            self.fault.lock().unwrap().take()
        } else {
            None
        };
        let lost = || Err(arco_core::Error::storage("injected: no answer"));
        match fault {
            None => {
                let write = self.inner.put(path, data, precondition);
                self.steps.run(write).await
            }
            Some(Fault::NotLanded) => lost(),
            Some(Fault::NotLandedAfter(pause)) => {
                pause.wait().await;
                lost()
            }
            Some(Fault::LostAnswer) => {
                self.inner.put(path, data, precondition).await?;
                lost()
            }
            Some(Fault::LostAnswerAfter(pause)) => {
                self.inner.put(path, data, precondition).await?;
                pause.wait().await;
                lost()
            }
            Some(Fault::LostAnswerPauseProof(pause)) => {
                self.inner.put(path, data, precondition).await?;
                *self.after_head.lock().unwrap() = Some(pause);
                lost()
            }
            Some(Fault::Delay(pause)) => {
                pause.wait().await;
                self.inner.put(path, data, precondition).await
            }
            Some(Fault::DelayedAnswer(pause)) => {
                let answer = self.inner.put(path, data, precondition).await?;
                pause.wait().await;
                Ok(answer)
            }
        }
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.count(|counts| counts.list += 1);
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<arco_core::storage::ListPage> {
        self.count(|counts| counts.list += 1);
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.count(|counts| counts.head += 1);
        if path.ends_with("ready-check") && self.fail_readiness.load(Ordering::Relaxed) {
            return Err(arco_core::Error::storage("denied for s3://catalog"));
        }
        if path.ends_with(HEAD)
            && let Some(message) = *self.probe_error.lock().unwrap()
        {
            return Err(arco_core::Error::storage(message));
        }
        self.steps.run(self.inner.head(path)).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

// ============================================================================
// Fixture
// ============================================================================

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap()
}

fn attestation() -> MarkerAttestation {
    MarkerAttestation {
        attested_by: "operator".into(),
        drain_attestation: "new root without writers".into(),
        attested_at_ms: 1,
    }
}

async fn mark(storage: &ScopedStorage) {
    let marker = FormatCapabilityMarkerV1::new(storage.scope(), attestation()).unwrap();
    publish_format_marker(storage, &marker).await.unwrap();
}

/// Gives `id` the right to create catalogs, or takes it away.
fn grant(id: &str, lifecycle_state: LifecycleState) -> MetastoreMutation {
    MetastoreMutation::GrantUpserted(GrantRecord {
        grant_id: format!("create-catalog-{id}"),
        object_id: WORKSPACE.into(),
        object_type: "METASTORE".into(),
        principal_id: id.into(),
        privilege: "CREATE_CATALOG".into(),
        owner: ADMIN.into(),
        lifecycle_state,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
        identity_cut: None,
    })
}

/// An empty permission ledger that is ready for its bootstrap.
async fn activate(data: &Arc<Backend>) {
    let workspace = ScopedStorage::new(data.clone(), TENANT, WORKSPACE).unwrap();
    activate_ledger_protocol(
        &workspace,
        LedgerDrainAttestation {
            attested_by: "operator".into(),
            deployment_id: "deployment-1".into(),
            statement: "new root without writers".into(),
            attested_at_ms: 1,
        },
    )
    .await
    .unwrap();
    mark(&workspace).await;
}

/// The ledger as the commands open it without `ARCO_INDEXED_CATALOG`.
fn ledger_without_publisher(data: &Arc<Backend>) -> MetastoreLedger {
    let workspace = ScopedStorage::new(data.clone(), TENANT, WORKSPACE).unwrap();
    MetastoreLedger::new(workspace).unwrap()
}

/// Bootstraps one bound administrator, or resumes that run.
async fn run_bootstrap(ledger: &MetastoreLedger, recover: bool) -> arco_catalog::Result<()> {
    let spec = BootstrapSpec {
        principal: ADMIN.into(),
        break_glass: Vec::new(),
        probe_principals: Vec::new(),
        starter_grants: Vec::new(),
        identity_cut: None,
        binding: Some(IdentityBinding::new(ISSUER, "sub")),
    };
    let run = ledger.bootstrap_metastore(&spec, "operator", recover);
    run.await.map(|_| ())
}

struct Metastore {
    data: Arc<Backend>,
    registry: Arc<Backend>,
    ledger: MetastoreLedger,
    indexed: ScopedStorage,
    operation_id: Uuid,
}

impl Metastore {
    fn take_calls(&self) -> (Counts, Counts) {
        (self.data.take_counts(), self.registry.take_counts())
    }

    fn allocation(&self) -> Allocation {
        Allocation::new(self.operation_id, FIRST_INCARNATION)
    }

    /// Puts an empty root of `other` in the place of HEAD and returns the old bytes.
    /// The allocation record and the claim stay as they are.
    async fn replace_root(&self, other: Allocation) -> Bytes {
        let head = self.indexed.get_raw(arco_indexed_state::HEAD).await;
        self.indexed.delete(arco_indexed_state::HEAD).await.unwrap();
        Authority::new(self.indexed.clone(), other)
            .initialize_empty()
            .await
            .unwrap();
        head.unwrap()
    }

    async fn restore_root(&self, head: Bytes) {
        self.indexed
            .put_raw(arco_indexed_state::HEAD, head, WritePrecondition::None)
            .await
            .unwrap();
    }

    /// Another operation, and this one in a later incarnation.
    fn other_allocations(&self) -> [Allocation; 2] {
        [
            Allocation::new(Uuid::new_v4(), FIRST_INCARNATION),
            Allocation::new(self.operation_id, FIRST_INCARNATION + 1),
        ]
    }

    /// A provisioned indexed root without a marker or permissions.
    async fn provisioned() -> Self {
        let data = Arc::new(Backend::default());
        let registry = Arc::new(Backend {
            steps: Arc::clone(&data.steps),
            ..Backend::default()
        });
        let operation_id = Uuid::new_v4();
        CatalogStorageProvisioner::new_indexed_metastore(
            registry.clone(),
            data.clone(),
            &scope(),
            "s3://catalog",
            operation_id,
        )
        .unwrap()
        .provision()
        .await
        .unwrap();
        let workspace = ScopedStorage::new(data.clone(), TENANT, WORKSPACE).unwrap();
        Self {
            ledger: MetastoreLedger::new(workspace)
                .unwrap()
                .published_by_caller(),
            indexed: ScopedStorage::new_metastore_scoped(data.clone(), &scope()).unwrap(),
            data,
            registry,
            operation_id,
        }
    }

    /// Bootstraps the permission ledger with one bound administrator, and
    /// publishes it.
    async fn bootstrap(&self) {
        self.bootstrap_ledger().await;
        self.publish().await.unwrap();
    }

    /// A new process that publishes the end of the permission ledger.
    async fn publish(&self) -> arco_catalog::Result<MetastoreLedgerWatermark> {
        let config = self.config();
        let binding = config.indexed_catalog.unwrap();
        let (registry, data) = (self.registry.clone(), self.data.clone());
        PermissionPublisher::open(&binding, "s3://catalog", registry, data)
            .await
            .unwrap()
            .publish()
            .await
    }

    /// The position that HEAD names.
    async fn position(&self) -> Option<(u64, String)> {
        let txn = self.engine().begin_points().await.unwrap();
        txn.permissions()
            .map(|named| (named.sequence, named.event_id.clone()))
    }

    async fn latest(&self) -> (u64, String) {
        let latest = self.ledger.latest_watermark().await.unwrap().unwrap();
        (latest.sequence, latest.event_id)
    }

    async fn bootstrap_ledger(&self) {
        activate(&self.data).await;
        run_bootstrap(&self.ledger, false).await.unwrap();
    }

    async fn ready() -> Self {
        let metastore = Self::provisioned().await;
        mark(&metastore.indexed).await;
        metastore.bootstrap().await;
        metastore
    }

    async fn append(&self, mutation: MetastoreMutation) {
        self.append_only(mutation).await;
        self.publish().await.unwrap();
    }

    /// Stops between the ledger and HEAD, as a crash would.
    async fn append_only(&self, mutation: MetastoreMutation) {
        let sequence = self
            .ledger
            .latest_watermark()
            .await
            .unwrap()
            .unwrap()
            .sequence
            + 1;
        let event =
            MetastoreEvent::new_scoped(&scope(), Uuid::new_v4().to_string(), sequence, mutation);
        self.ledger.append_owned(&event).await.unwrap();
    }

    /// Grow the prefix without growing the live permission set.
    async fn append_until(&self, sequence: u64) {
        for _ in self.latest().await.0..sequence {
            self.append_only(grant("padding", LifecycleState::Active))
                .await;
        }
        assert_eq!(self.latest().await.0, sequence);
    }

    /// The checkpoint selected by this HEAD, which may be behind its position.
    async fn checkpoint_digest(&self, position: &(u64, String)) -> String {
        let txn = self.engine().begin_points().await.unwrap();
        let checkpoint = txn.permission_checkpoint().unwrap();
        assert_eq!(checkpoint.position.sequence, position.0);
        assert_eq!(checkpoint.position.event_id, position.1);
        let path = checkpoint_path(&checkpoint.digest);
        let bytes = self.data.inner.get(&path).await.unwrap();
        assert_eq!(usize::try_from(checkpoint.bytes).unwrap(), bytes.len());
        assert_eq!(hex::encode(Sha256::digest(&bytes)), checkpoint.digest);
        checkpoint.digest.clone()
    }

    /// Adds a bound principal that may create catalogs.
    async fn creator(&self, id: &str) {
        self.principal(id, LifecycleState::Active).await;
        self.append(MetastoreMutation::PrincipalIdentityBound {
            principal_id: id.into(),
            binding: IdentityBinding::new(ISSUER, "sub"),
        })
        .await;
        self.create_catalog_grant(id, LifecycleState::Active).await;
    }

    async fn principal(&self, id: &str, lifecycle_state: LifecycleState) {
        self.append(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: id.into(),
            name: id.into(),
            principal_kind: PrincipalKind::User,
            owner: ADMIN.into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        }))
        .await;
    }

    /// Leaves an entry as an interrupted append does: only its intent, or
    /// everything but the latest watermark.
    async fn interrupted_append(&self, mutation: MetastoreMutation, landed: bool) {
        let ledger = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/");
        let mut state = self.data.contents(&ledger).await;
        self.append_only(mutation).await;
        let newer = self.data.contents(&ledger).await;
        state.extend(newer.into_iter().filter(|(path, _)| {
            if landed {
                !path.ends_with(LATEST_WATERMARK)
            } else {
                path.contains("/metastore-intents/")
            }
        }));
        self.data.put_back(&ledger, &state).await;
    }

    /// Everything but the audit records of requests.
    async fn unaudited_contents(&self) -> BTreeMap<String, Bytes> {
        let mut contents = self.data.contents("").await;
        contents.retain(|path, _| !path.contains("/decision-audit/"));
        contents
    }

    async fn create_catalog_grant(&self, id: &str, lifecycle_state: LifecycleState) {
        self.append(grant(id, lifecycle_state)).await;
    }

    fn config(&self) -> Config {
        let mut config = Config {
            debug: false,
            posture: Posture::Private,
            indexed_catalog: Some(IndexedCatalogConfig {
                tenant_id: TENANT.into(),
                workspace_id: WORKSPACE.into(),
                metastore_id: WORKSPACE.into(),
                registry_bucket: "s3://registry".into(),
                operation_id: self.operation_id,
            }),
            ..Config::default()
        };
        config.storage.bucket = Some("s3://catalog".into());
        config.jwt.hs256_secret = Some(KEY.into());
        config.jwt.issuer = Some(ISSUER.into());
        config.jwt.audience = Some(AUDIENCE.into());
        config
    }

    async fn open(&self, config: Config) -> arco_core::Result<Server> {
        Server::with_storage_backend(config, self.data.clone())
            .open_indexed_catalog(self.registry.clone())
            .await
    }

    /// A new server process over the same storage.
    async fn server(&self) -> Router {
        self.open(self.config()).await.unwrap().test_router()
    }

    async fn head_version(&self) -> String {
        self.data
            .objects(&format!("tenant={TENANT}/metastore={WORKSPACE}/"))
            .await
            .into_iter()
            .find(|(path, _)| path.ends_with(HEAD))
            .unwrap()
            .1
    }

    fn engine(&self) -> Authority {
        Authority::new(self.indexed.clone(), self.allocation())
    }

    /// Every cell of the selected revision.
    async fn cells(&self) -> BTreeMap<String, Value> {
        let authority = self.engine();
        let current = authority.capture_current().await.unwrap();
        let mut cells = BTreeMap::new();
        for (from, to) in [("a", "kv/"), ("kv/", "kv0"), ("kv0", "z")] {
            let rows = authority.scan_at(current.token(), from, to, 128).await;
            let rows = rows.unwrap();
            assert!(rows.complete);
            for (key, bytes) in rows.entries {
                cells.insert(key, serde_json::from_slice(&bytes).unwrap_or(Value::Null));
            }
        }
        cells
    }

    /// Selected audit rows, and the number of selected receipts.
    async fn selected(&self) -> (Vec<Value>, usize) {
        let cells = self.cells().await;
        let family = |prefix: &str| {
            let rows = cells.iter().filter(|(key, _)| key.starts_with(prefix));
            rows.map(|(_, row)| row.clone()).collect::<Vec<_>>()
        };
        (family("audit/"), family("receipt/").len())
    }

    /// Replaces the guard of a catalog, or removes it, as a later command would.
    async fn set_guard(&self, id: &str, guard: Option<(&str, &str)>) {
        let key = format!("guard/1/{id}");
        let mut txn = self.engine().begin_points().await.unwrap();
        if let Some((owner, state)) = guard {
            let row = format!(r#"{{"version":1,"owner":"{owner}","state":"{state}"}}"#);
            txn.put(&key, row.into_bytes()).await.unwrap();
        } else {
            assert!(txn.remove(&key).await.unwrap());
        }
        txn.publish().await.unwrap();
    }
}

// ============================================================================
// Requests
// ============================================================================

#[derive(Debug, PartialEq)]
struct Answer {
    status: StatusCode,
    retry_after: bool,
    /// Every header, in one order.
    headers: Vec<(String, String)>,
    /// The body as it was sent, and what it says.
    raw: String,
    body: Value,
}

impl Answer {
    /// Everything a caller sees, with the name they asked for left out.
    fn without(&self, name: &str) -> (StatusCode, Vec<(String, String)>, String) {
        let raw = self.raw.replace(name, "NAME");
        (self.status, self.headers.clone(), raw)
    }
}

/// A fresh `UUIDv7` at `ms`, always the same for one label.
fn key_at(label: &str, ms: u64) -> String {
    let mut hasher = std::hash::DefaultHasher::new();
    label.hash(&mut hasher);
    let mut random = [0; 10];
    random[..8].copy_from_slice(&hasher.finish().to_be_bytes());
    uuid::Builder::from_unix_timestamp_millis(ms, &random)
        .into_uuid()
        .to_string()
}

static START_MS: LazyLock<u64> =
    LazyLock::new(|| Utc::now().timestamp_millis().try_into().unwrap());

fn key(label: &str) -> String {
    key_at(label, *START_MS)
}

async fn send(
    server: &Router,
    method: &str,
    path: &str,
    who: &str,
    key: &str,
    body: Value,
) -> Answer {
    send_as(server, method, path, (TENANT, WORKSPACE, who), key, body).await
}

async fn send_as(
    server: &Router,
    method: &str,
    path: &str,
    (tenant, workspace, who): (&str, &str, &str),
    key: &str,
    body: Value,
) -> Answer {
    let token = encode(
        &Header::default(),
        &json!({
            "iss": ISSUER, "aud": AUDIENCE, "sub": who, "tenant": tenant,
            "workspace": workspace, "exp": Utc::now().timestamp() + 600,
        }),
        &EncodingKey::from_secret(KEY.as_bytes()),
    )
    .unwrap();
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("x-request-id", "test-request");
    if !key.is_empty() {
        request = request.header("idempotency-key", key);
    }
    let response = server
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let retry_after = response.headers().contains_key("retry-after");
    let mut headers: Vec<_> = response
        .headers()
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
        .collect();
    headers.sort();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Answer {
        status,
        retry_after,
        headers,
        raw: String::from_utf8(bytes.to_vec()).unwrap(),
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

async fn create(server: &Router, who: &str, label: &str, name: &str) -> Answer {
    send(
        server,
        "POST",
        "/api/v1/catalogs",
        who,
        &key(label),
        json!({"name": name}),
    )
    .await
}

async fn get(server: &Router, who: &str, name: &str) -> Answer {
    send(
        server,
        "GET",
        &format!("/api/v1/catalogs/{name}"),
        who,
        "",
        Value::Null,
    )
    .await
}

// ============================================================================
// Cases
// ============================================================================

#[tokio::test]
async fn create_and_get_return_the_same_catalog_and_write_no_legacy_object() {
    let metastore = Metastore::ready().await;
    let legacy_root = format!("tenant={TENANT}/workspace={WORKSPACE}/");
    let before = metastore.data.objects(&legacy_root).await;
    let server = metastore.server().await;

    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    let fields: Vec<_> = created.body.as_object().unwrap().keys().cloned().collect();
    assert_eq!(fields, ["created_at", "id", "name", "updated_at"]);
    assert_eq!(created.body["name"], "sales");

    for server in [&server, &metastore.server().await] {
        let read = get(server, ADMIN, "sales").await;
        assert_eq!(read.status, StatusCode::OK);
        assert_eq!(read.raw, created.raw);
    }
    assert_eq!(metastore.data.objects(&legacy_root).await, before);

    // Exactly five cells: audit row, guard, catalog, name and receipt.
    let cells = metastore.cells().await;
    let id = created.body["id"].as_str().unwrap();
    let prefixes = [
        "audit/00000000000000000001/00".to_owned(),
        format!("guard/1/{id}"),
        "kv/0101".into(),
        "kv/0201".into(),
        format!("receipt/{}/", key("k1").replace('-', "")),
    ];
    assert_eq!(cells.len(), prefixes.len());
    for ((cell, row), prefix) in cells.iter().zip(&prefixes) {
        assert!(cell.starts_with(prefix), "{cell} {prefix}");
        assert!(row["version"].is_u64(), "{cell}");
    }
    let rows: Vec<_> = cells.values().collect();
    assert_eq!(
        *rows[1],
        json!({"version": 1, "owner": ADMIN, "state": "active"})
    );
    assert_eq!(*rows[3], json!({"version": 1, "id": id}));
    assert_eq!(rows[4]["target"], format!("METASTORE:{WORKSPACE}"));
    assert_eq!(rows[4]["result"]["type"], "catalog.v1");
    assert_eq!(rows[4]["result"]["body"], created.body);
    let audit = rows[0];
    assert_eq!(audit["principal"], ADMIN);
    assert_eq!(audit["family"], "create_catalog");
    assert_eq!(audit["receipt"], key("k1"));
    assert_eq!(audit["identity"], "unchecked");
    let latest = metastore.ledger.latest_watermark().await.unwrap().unwrap();
    assert_eq!(
        audit["permissions"],
        json!({"sequence": latest.sequence, "event_id": latest.event_id})
    );
    assert_eq!(audit["decisions"].as_array().unwrap().len(), 1);
    assert_eq!(audit["decisions"][0]["privilege"], "CREATE_CATALOG");
}

#[tokio::test]
async fn invalid_requests_publish_nothing() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let before = metastore.head_version().await;
    for body in [
        json!({"name": "sales", "description": "not supported yet"}),
        json!({"name": " "}),
        json!({"name": "n".repeat(256)}),
        json!({}),
    ] {
        let answer = send(&server, "POST", "/api/v1/catalogs", ADMIN, &key("k1"), body).await;
        assert!(answer.status.is_client_error(), "{}", answer.status);
    }
    assert_eq!(metastore.head_version().await, before);
    // The caller's ID is stored in each record, so its length has a limit.
    let long = "p".repeat(900);
    metastore.creator(&long).await;
    let head = metastore.head_version().await;
    let answer = create(&server, &long, "k1", "sales").await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{}", answer.body);
    assert_eq!(metastore.head_version().await, head);
    // The longest valid name still fits.
    let answer = create(&server, ADMIN, "k2", &"\"".repeat(255)).await;
    assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);
}

#[tokio::test]
async fn a_lost_answer_is_recovered_and_replays_on_a_new_server() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.arm(Fault::LostAnswer);
    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);

    let head = metastore.head_version().await;
    for server in [server, metastore.server().await] {
        let replay = create(&server, ADMIN, "k1", "sales").await;
        assert_eq!(replay.status, StatusCode::CREATED);
        assert_eq!(replay, created);
    }
    assert_eq!(metastore.head_version().await, head, "a replay wrote");
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// Storage has already captured the HEAD that proves the write. Only another
/// HEAD read after that proof can observe a permission-only change here.
#[tokio::test]
async fn a_revoke_during_lost_answer_proof_hides_the_committed_result() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let (reached, resume) = metastore.data.arm_paused(Fault::LostAnswerPauseProof);
    let request = create(&server, "bob", "k1", "sales");
    tokio::pin!(request);
    tokio::select! {
        reached = reached => reached.unwrap(),
        answer = &mut request => panic!("skipped outcome proof: {answer:?}"),
    }
    let engine = metastore.engine();
    let saved = engine.capture_current().await.unwrap().token().clone();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    assert_eq!(engine.capture_current().await.unwrap().token(), &saved);
    let after_revoke = metastore.head_version().await;
    resume.send(()).unwrap();
    let answer = request.await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    assert!(answer.retry_after);
    assert_eq!(metastore.head_version().await, after_revoke);

    metastore
        .create_catalog_grant("bob", LifecycleState::Active)
        .await;
    let head = metastore.head_version().await;
    let replay = create(&server, "bob", "k1", "sales").await;
    assert_eq!(replay.status, StatusCode::CREATED);
    assert_eq!(get(&server, "bob", "sales").await.raw, replay.raw);
    assert!(!answer.raw.contains(replay.body["id"].as_str().unwrap()));
    assert_eq!(metastore.head_version().await, head);
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// Publication settled, but its final disclosure check failed. Later commands
/// can still proceed and replay must not duplicate the original mutation.
#[tokio::test]
async fn a_failed_final_pin_after_recovery_keeps_the_answer_unknown() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.take_counts();
    let (reached, resume) = metastore.data.arm_paused(Fault::LostAnswerPauseProof);
    let request = create(&server, ADMIN, "k1", "sales");
    tokio::pin!(request);
    tokio::select! {
        reached = reached => reached.unwrap(),
        answer = &mut request => panic!("skipped outcome proof: {answer:?}"),
    }
    metastore.data.fail_next_head.store(true, Ordering::Relaxed);
    resume.send(()).unwrap();
    let answer = request.await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    assert!(answer.retry_after);
    assert!(!metastore.data.fail_next_head.load(Ordering::Relaxed));
    assert_eq!(metastore.data.take_counts().put, 1);

    let next = create(&server, ADMIN, "k2", "inventory").await;
    assert_eq!(next.status, StatusCode::CREATED);
    let head = metastore.head_version().await;
    let replay = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(replay.status, StatusCode::CREATED);
    assert_eq!(get(&server, ADMIN, "sales").await.raw, replay.raw);
    assert_eq!(metastore.head_version().await, head);
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
}

#[tokio::test]
async fn an_unproved_write_is_reported_as_unknown_and_can_be_retried() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.take_counts();
    metastore.data.arm(Fault::NotLanded);
    let unknown = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(
        metastore.data.take_counts().put,
        1,
        "HEAD was written again"
    );
    assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    assert!(unknown.retry_after);
    assert_eq!(
        get(&server, ADMIN, "sales").await.status,
        StatusCode::NOT_FOUND
    );
    let retried = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(retried.status, StatusCode::CREATED);
}

#[tokio::test]
async fn a_revoked_caller_learns_nothing_from_a_retry_a_replay_or_a_lost_answer() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;

    // Revoked while the write of an allowed request is on its way. The new
    // position is a new HEAD, so the write fails and is authorized again.
    let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
    let task = tokio::spawn({
        let server = server.clone();
        async move { create(&server, "bob", "k1", "sales").await }
    });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let head = metastore.head_version().await;
    resume.send(()).unwrap();
    assert_eq!(task.await.unwrap().status, StatusCode::FORBIDDEN);
    assert_eq!(metastore.head_version().await, head);

    // Revoked after the write landed and before its answer was recovered.
    metastore
        .create_catalog_grant("bob", LifecycleState::Active)
        .await;
    let (reached, resume) = metastore.data.arm_paused(Fault::LostAnswerAfter);
    let task = tokio::spawn({
        let server = server.clone();
        async move { create(&server, "bob", "k1", "sales").await }
    });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    resume.send(()).unwrap();
    let unknown = task.await.unwrap();
    assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");

    // Revoked before a replay: an existing receipt, an existing name and a
    // new name all get the same answer.
    for (key, name) in [("k1", "sales"), ("k2", "sales"), ("k3", "new")] {
        let refused = create(&server, "bob", key, name).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
        assert_eq!(refused.body["message"], "catalog creation is forbidden");
    }
    metastore
        .create_catalog_grant("bob", LifecycleState::Active)
        .await;
    let replay = create(&server, "bob", "k1", "sales").await;
    assert_eq!(replay.status, StatusCode::CREATED);
    assert_eq!(metastore.selected().await.0.len(), 1);
}

/// A late success is proof of publication. It cannot authorize the response.
#[tokio::test]
async fn a_revoke_before_a_successful_reply_hides_the_saved_result() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let (reached, resume) = metastore.data.arm_paused(Fault::DelayedAnswer);
    let request = create(&server, "bob", "k1", "sales");
    tokio::pin!(request);
    tokio::select! {
        reached = reached => reached.unwrap(),
        answer = &mut request => panic!("skipped publication: {answer:?}"),
    }
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let head = metastore.head_version().await;
    resume.send(()).unwrap();
    let answer = request.await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
    let saved = get(&server, ADMIN, "sales").await;
    assert_eq!(saved.status, StatusCode::OK);
    assert!(!answer.raw.contains(saved.body["id"].as_str().unwrap()));
    assert_eq!(metastore.head_version().await, head);
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// Both the original admission and the final disclosure must allow the caller.
#[tokio::test]
async fn a_get_and_a_replay_need_permission_at_both_pins() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, "bob", "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    let request = |replay: bool| {
        let server = server.clone();
        async move {
            if replay {
                create(&server, "bob", "k1", "sales").await
            } else {
                get(&server, "bob", "sales").await
            }
        }
    };
    for (replay, allowed, refused) in [
        (false, StatusCode::OK, StatusCode::NOT_FOUND),
        (true, StatusCode::CREATED, StatusCode::FORBIDDEN),
    ] {
        // Pinned before the revoke. Another request loads the newer position first.
        let (reached, resume) = metastore.data.pause_after_pin();
        let task = tokio::spawn(request(replay));
        reached.await.unwrap();
        metastore.principal("bob", LifecycleState::Disabled).await;
        let denied = request(replay).await;
        assert_eq!(denied.status, refused);
        resume.send(()).unwrap();
        let answer = task.await.unwrap();
        assert_eq!(answer, denied);

        // Pinned before the grant. The newer position grants it nothing.
        let (reached, resume) = metastore.data.pause_after_pin();
        let task = tokio::spawn(request(replay));
        reached.await.unwrap();
        metastore.principal("bob", LifecycleState::Active).await;
        assert_eq!(request(replay).await.status, allowed);
        resume.send(()).unwrap();
        assert_eq!(task.await.unwrap().status, refused);
    }
}

/// A crash between the ledger and HEAD: the entry exists and has no effect.
#[tokio::test]
async fn an_entry_has_no_effect_until_head_names_it() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let warm = metastore.server().await;
    let mut names = ["a", "b", "c"].into_iter();
    for (state, before, after) in [
        (
            LifecycleState::Deleted,
            StatusCode::CREATED,
            StatusCode::FORBIDDEN,
        ),
        (
            LifecycleState::Active,
            StatusCode::FORBIDDEN,
            StatusCode::CREATED,
        ),
    ] {
        let position = metastore.position().await.unwrap();
        metastore.append_only(grant("bob", state)).await;
        let entry = metastore.latest().await;
        assert_ne!(entry, position);
        for server in [&warm, &metastore.server().await] {
            let name = names.next().unwrap_or("d");
            let answer = create(server, "bob", name, name).await;
            assert_eq!(answer.status, before, "{}", answer.body);
        }
        if before == StatusCode::CREATED {
            // The records name the prefix that decided, not the newer one.
            for audit in metastore.selected().await.0 {
                assert_eq!(audit["permissions"]["event_id"], position.1);
            }
        }
        // Another process finds the entry and publishes it. It adds none.
        let published = metastore.publish().await.unwrap();
        assert_eq!((published.sequence, published.event_id), entry);
        assert_eq!(metastore.latest().await, entry);
        assert_eq!(metastore.position().await.unwrap(), entry);
        let head = metastore.head_version().await;
        metastore.publish().await.unwrap();
        assert_eq!(metastore.head_version().await, head, "published twice");
        for server in [&warm, &metastore.server().await] {
            let label = format!("after-{after}");
            let answer = create(server, "bob", &label, "later").await;
            assert_eq!(answer.status, after, "{}", answer.body);
        }
    }
}

#[tokio::test]
async fn a_lost_reply_of_a_position_is_settled_by_head() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    for (fault, state, writes, expected) in [
        (
            Fault::LostAnswer,
            LifecycleState::Deleted,
            1,
            StatusCode::FORBIDDEN,
        ),
        (
            Fault::NotLanded,
            LifecycleState::Active,
            2,
            StatusCode::CREATED,
        ),
    ] {
        metastore.append_only(grant("bob", state)).await;
        let entry = metastore.latest().await;
        metastore.data.arm(fault);
        metastore.data.take_counts();
        let published = metastore.publish().await.unwrap();
        assert_eq!(metastore.data.take_counts().put, writes);
        assert_eq!((published.sequence, published.event_id), entry);
        assert_eq!(metastore.latest().await, entry, "another entry was added");
        assert_eq!(metastore.position().await.unwrap(), entry);
        assert_eq!(create(&server, "bob", "k", "sales").await.status, expected);
    }
}

#[tokio::test]
async fn two_publishers_never_move_the_position_back() {
    let metastore = Arc::new(Metastore::ready().await);
    metastore
        .append_only(grant("bob", LifecycleState::Active))
        .await;
    let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
    let late = tokio::spawn({
        let metastore = Arc::clone(&metastore);
        async move { metastore.publish().await }
    });
    reached.await.unwrap();
    metastore
        .append_only(grant("bob", LifecycleState::Deleted))
        .await;
    let last = metastore.latest().await;
    metastore.publish().await.unwrap();
    assert_eq!(metastore.position().await.unwrap(), last);
    let head = metastore.head_version().await;
    resume.send(()).unwrap();
    // It pins again and finds that HEAD covers its entry.
    let published = late.await.unwrap().unwrap();
    assert_eq!((published.sequence, published.event_id), last);
    assert_eq!(metastore.head_version().await, head);
}

/// The publisher reads the ledger in the bucket of the root and no other one.
#[tokio::test]
async fn a_ledger_in_another_bucket_is_never_published() {
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    let other = Arc::new(Backend::default());
    activate(&other).await;
    run_bootstrap(&ledger_without_publisher(&other), false)
        .await
        .unwrap();
    other.take_counts();
    assert!(metastore.publish().await.is_err());
    assert_eq!(metastore.position().await, None);
    assert_eq!(other.take_counts(), Counts::default());
}

/// The reservation and the watermark still name the entry, but it is gone.
#[tokio::test]
async fn a_position_whose_entry_is_gone_is_neither_confirmed_nor_extended() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let warm = metastore.server().await;
    let created = create(&warm, "bob", "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let position = metastore.position().await.unwrap();
    let workspace = format!("tenant={TENANT}/workspace={WORKSPACE}");
    let event = format!("{workspace}/ledger/metastore/{}.json", position.1);
    let intent = format!(
        "{workspace}/ledger/metastore-intents/{:020}.json",
        position.0
    );
    let head = metastore.head_version().await;
    for later in [false, true] {
        if later {
            metastore
                .append_only(grant("carol", LifecycleState::Active))
                .await;
        }
        for path in [&event, &intent] {
            let bytes = metastore.data.inner.get(path).await.unwrap();
            metastore.data.inner.delete(path).await.unwrap();
            assert!(metastore.publish().await.is_err(), "{later} {path}");
            let put = metastore
                .data
                .inner
                .put(path, bytes, WritePrecondition::None);
            put.await.unwrap();
        }
        assert_eq!(metastore.head_version().await, head);
    }
    // The same for a running server that extends the prefix it has.
    metastore.publish().await.unwrap();
    metastore.data.inner.delete(&event).await.unwrap();
    assert_unavailable(&create(&warm, "bob", "k1", "new").await);
}

/// The ledger loses the entry after the first attempt proved it.
#[tokio::test]
async fn a_publisher_never_confirms_less_than_it_set_out_to_cover() {
    let metastore = Arc::new(Metastore::ready().await);
    metastore.creator("bob").await;
    let ledger = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/");
    let older = metastore.data.contents(&ledger).await;
    let position = metastore.position().await;
    for replaced in [false, true] {
        metastore
            .append_only(grant("bob", LifecycleState::Deleted))
            .await;
        let (reached, resume) = metastore.data.arm_paused(Fault::NotLandedAfter);
        let publisher = tokio::spawn({
            let metastore = Arc::clone(&metastore);
            async move { metastore.publish().await }
        });
        reached.await.unwrap();
        metastore.data.put_back(&ledger, &older).await;
        if replaced {
            metastore
                .append_only(grant("carol", LifecycleState::Active))
                .await;
        }
        resume.send(()).unwrap();
        assert!(publisher.await.unwrap().is_err(), "replaced: {replaced}");
        assert_eq!(metastore.position().await, position);
        metastore.data.put_back(&ledger, &older).await;
    }
}

/// A revoke cannot be undone by putting older ledger objects back.
#[tokio::test]
async fn an_older_or_other_ledger_never_replaces_the_published_one() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let warm = metastore.server().await;
    let created = create(&warm, "bob", "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let ledger = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/");
    let older = metastore.data.contents(&ledger).await;
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    assert_eq!(
        create(&warm, "bob", "k1", "new").await.status,
        StatusCode::FORBIDDEN
    );
    let (head, position) = (
        metastore.head_version().await,
        metastore.position().await.unwrap(),
    );

    metastore.data.put_back(&ledger, &older).await;
    for other_entry in [false, true] {
        if other_entry {
            // The place of the revoke now has another entry, then a later one follows.
            for id in ["carol", "dave"] {
                metastore
                    .append_only(grant(id, LifecycleState::Active))
                    .await;
                assert!(metastore.publish().await.is_err());
            }
            assert!(metastore.latest().await.0 > position.0);
        }
        assert!(metastore.publish().await.is_err());
        assert_eq!(metastore.head_version().await, head);
        // The running server has the proven prefix. A new one cannot prove it.
        assert_eq!(
            create(&warm, "bob", "k1", "new").await.status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(get(&warm, ADMIN, "sales").await.status, StatusCode::OK);
        let cold = metastore.server().await;
        for who in [ADMIN, "bob"] {
            assert_unavailable(&create(&cold, who, "k1", "new").await);
        }
    }
}

/// A running server saw the revoke. Old storage cannot undo it, whether HEAD or
/// the whole root goes back, and whether or not maintenance runs on it.
#[tokio::test]
async fn a_running_server_refuses_an_older_head() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let warm = metastore.server().await;
    let created = create(&warm, "bob", "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let root = format!("tenant={TENANT}/metastore={WORKSPACE}/indexed/");
    let older = metastore.data.contents(&root).await;
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    assert_eq!(
        create(&warm, "bob", "k2", "new").await.status,
        StatusCode::FORBIDDEN
    );
    let newer = metastore.data.contents(&root).await;

    metastore.data.put_back(&root, &older).await;
    for step in ["old", "packed", "checkpoint"] {
        match step {
            "packed" => {
                metastore.engine().pack().await.unwrap();
            }
            "checkpoint" => {
                metastore.engine().checkpoint().await.unwrap();
            }
            _ => {}
        }
        let head = metastore.head_version().await;
        for (who, label, name) in [
            ("bob", "k1", "sales"),
            ("bob", "k2", "new"),
            (ADMIN, "k3", "new"),
        ] {
            let answer = create(&warm, who, label, name).await;
            assert!(answer.status.is_server_error(), "{step}: {}", answer.body);
        }
        assert!(get(&warm, ADMIN, "sales").await.status.is_server_error());
        assert_eq!(metastore.head_version().await, head);
    }
    metastore.data.put_back(&root, &newer).await;
    assert_eq!(get(&warm, ADMIN, "sales").await.raw, created.raw);
}

/// Failure to fetch a packed page must not erase the observation of HEAD.
#[tokio::test]
async fn a_failed_packed_root_read_still_fences_an_older_head() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let warm = metastore.server().await;
    let replay = || create(&warm, "bob", "k1", "sales");
    assert_eq!(replay().await.status, StatusCode::CREATED);
    let root = format!("tenant={TENANT}/metastore={WORKSPACE}/indexed/");
    let older = metastore.data.contents(&root).await;
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let engine = metastore.engine();
    engine.pack().await.unwrap();
    let newer = metastore.data.contents(&root).await;
    let packs = engine.selected_pack_paths().await.unwrap().1;
    assert!(!packs.is_empty());
    for path in packs {
        metastore.indexed.delete(&path).await.unwrap();
    }
    // A caller denied by the metastore needs no packed data. Use an authorized
    // read so the missing page is actually required and the request fails.
    assert!(get(&warm, ADMIN, "sales").await.status.is_server_error());

    metastore.data.put_back(&root, &older).await;
    let stale = replay().await;
    assert!(
        stale.status.is_server_error(),
        "stale replay: {}",
        stale.status
    );
    metastore.data.put_back(&root, &newer).await;
    assert_eq!(replay().await.status, StatusCode::FORBIDDEN);
}

/// A cancelled replay still witnesses a permission-only advance. Replacing
/// HEAD with its earlier bytes must not let a pending create retry on that base.
#[tokio::test]
async fn a_cancelled_replay_fences_a_stale_writer_after_head_rollback() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let writer = metastore.server().await;
    let peer = metastore.server().await;
    let created = create(&writer, "bob", "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let engine = metastore.engine();
    let before = engine.capture_current().await.unwrap().token().clone();
    let read_head = || metastore.indexed.get_raw(arco_indexed_state::HEAD);
    let allowed = read_head().await.unwrap();

    // Hold an authorized PUT while the publisher moves only the permission position.
    let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
    let pending = tokio::spawn({
        let writer = writer.clone();
        async move { create(&writer, "bob", "k2", "inventory").await }
    });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let revoked = read_head().await.unwrap();
    assert_ne!(revoked, allowed);
    assert_eq!(engine.capture_current().await.unwrap().token(), &before);
    let denied = create(&peer, "bob", "k1", "sales").await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);

    // Only the peer finishes loading the revoke. The writer loses its request
    // after it has pinned the same HEAD, before it can refresh permissions.
    let (pinned, _hold) = metastore.data.pause_after_pin();
    tokio::select! {
        reached = pinned => reached.unwrap(),
        answer = create(&writer, "bob", "k1", "sales") => panic!("unexpected replay: {answer:?}"),
    }

    // The new storage version defeats the delayed PUT. The witness must also
    // reject the older bytes on the retry, even with the old grant cached.
    metastore.restore_root(allowed).await;
    let rolled_back = metastore.head_version().await;
    resume.send(()).unwrap();
    let late = pending.await.unwrap();
    assert!(late.status.is_server_error(), "{}", late.body);
    for server in [&writer, &peer] {
        let replay = create(server, "bob", "k1", "sales").await;
        assert!(replay.status.is_server_error(), "{}", replay.body);
        assert!(!replay.raw.contains(created.body["id"].as_str().unwrap()));
    }
    assert_eq!(metastore.head_version().await, rolled_back);

    metastore.restore_root(revoked).await;
    for server in [&writer, &peer] {
        assert_eq!(create(server, "bob", "k1", "sales").await, denied);
        assert_eq!(get(server, ADMIN, "sales").await.raw, created.raw);
    }
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// The server learned of the revoke from HEAD but could not load it. A later
/// prefix with another entry in that place is refused all the same.
#[tokio::test]
async fn a_position_that_was_never_loaded_must_be_in_every_later_prefix() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let warm = metastore.server().await;
    let created = create(&warm, "bob", "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let ledger = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/");
    let root = format!("tenant={TENANT}/metastore={WORKSPACE}/indexed/");
    let older = [
        (&ledger, metastore.data.contents(&ledger).await),
        (&root, metastore.data.contents(&root).await),
    ];
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    // This binding sees the position while opening its allocation. It does
    // not receive a request until storage has moved to a different prefix.
    let opened = metastore.server().await;
    let revoke = metastore.latest().await.1;
    let event = format!("{ledger}metastore/{revoke}.json");
    metastore.data.inner.delete(&event).await.unwrap();
    assert_unavailable(&create(&warm, "bob", "k2", "new").await);

    for (prefix, contents) in &older {
        metastore.data.put_back(prefix, contents).await;
    }
    // Two other entries, so that HEAD is ahead of everything the server saw.
    for id in ["carol", "dave"] {
        metastore
            .create_catalog_grant(id, LifecycleState::Active)
            .await;
    }
    assert_unavailable(&create(&warm, "bob", "k2", "new").await);
    assert_unavailable(&create(&opened, "bob", "k2", "new").await);
    // A server that starts now has seen nothing and cannot notice.
    let cold = create(&metastore.server().await, "bob", "k2", "new").await;
    assert_eq!(cold.status, StatusCode::CREATED);
}

/// A refused create costs one read of HEAD and the checks around it, so neither
/// the answer nor the work shows whether a receipt or a name exists.
#[tokio::test]
async fn a_refused_create_does_the_same_work_whatever_is_stored() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, "bob", "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    for packed in [false, true] {
        if packed {
            metastore.engine().pack().await.unwrap();
        }
        // Loads the permissions, so that each measured request is warm.
        create(&server, "bob", "k0", "sales").await;
        let mut seen = Vec::new();
        for (label, name) in [("k1", "sales"), ("k2", "sales"), ("k3", "new")] {
            metastore.data.take_counts();
            metastore.registry.take_counts();
            let answer = create(&server, "bob", label, name).await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN);
            let counts = metastore.data.take_counts();
            assert_eq!(counts.get_range, 0, "refusal read a tree, packed={packed}");
            seen.push((answer, counts, metastore.registry.take_counts()));
        }
        println!(
            "refused create, packed {packed}: {:?} {:?}",
            seen[0].1, seen[0].2
        );
        assert!(seen.iter().all(|one| *one == seen[0]), "{seen:?}");
    }
}

/// Every other operation on the ledger is refused before it settles or writes
/// anything, because its caller would report a change that no request on the
/// indexed root uses.
#[tokio::test]
async fn other_writers_cannot_change_a_ledger_that_head_does_not_cover() {
    for state in ["intent", "landed", "settled"] {
        let metastore = Metastore::ready().await;
        metastore.creator("bob").await;
        let position = metastore.position().await;
        let sequence = metastore.latest().await.0 + 1;
        let entry = grant("bob", LifecycleState::Deleted);
        if state == "settled" {
            // Nothing is left to write, but HEAD does not name the entry.
            metastore.append_only(entry).await;
        } else {
            metastore.interrupted_append(entry, state == "landed").await;
        }
        let before = metastore.data.contents("").await;
        // The ledger as every route and command opens it, a new one each time.
        let workspace = ScopedStorage::new(metastore.data.clone(), TENANT, WORKSPACE).unwrap();
        let ledger = || ledger_without_publisher(&metastore.data);
        let revoke = MetastoreEvent::new_scoped(
            &scope(),
            Uuid::new_v4().to_string(),
            sequence,
            grant("bob", LifecycleState::Deleted),
        );
        let root = key("root");
        for _ in 0..2 {
            let mut refused = vec![
                ledger().append_event(&revoke).await.unwrap_err(),
                ledger().append_owned(&revoke).await.unwrap_err(),
                ledger().governance_mutation_view().await.unwrap_err(),
                ledger().recover_slots().await.unwrap_err(),
                ledger().repair_head().await.unwrap_err(),
                ledger().repair_slots("operator").await.unwrap_err(),
                publish_storage_governance_projection(&workspace)
                    .await
                    .unwrap_err(),
                revoke_managed_root(&workspace, &root, None)
                    .await
                    .unwrap_err(),
                publish_metastore_projection_set(&workspace, &ProjectionSet { files: vec![] }, 0)
                    .await
                    .unwrap_err(),
                // There is no table history, so this run has nothing to deliver.
                deliver_selected_table_securables(
                    &workspace,
                    &CatalogAuthorityBindings::default(),
                    32,
                )
                .await
                .unwrap_err(),
            ];
            if state == "landed" {
                // A reader would move the watermark over the landed entry.
                refused.push(ledger().latest_watermark().await.unwrap_err());
            }
            for (number, error) in refused.iter().enumerate() {
                assert!(
                    error.to_string().contains("indexed root"),
                    "{state} {number}: {error}"
                );
            }
            assert_eq!(metastore.data.contents("").await, before);
        }
        assert_eq!(metastore.position().await, position);
        // The publisher settles the same entry, and the revoke has its effect.
        let published = metastore.publish().await.unwrap();
        assert_eq!(published.sequence, sequence);
        let answer = create(&metastore.server().await, "bob", "k1", "sales").await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN);
    }
}

/// A failed request does not tell whether an indexed root exists. This metastore
/// has one, so a change that goes through took the failure for its absence.
#[tokio::test]
async fn a_failed_check_for_an_indexed_root_refuses_the_change() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let sequence = metastore.latest().await.0 + 1;
    let revoke = grant("bob", LifecycleState::Deleted);
    // There is something to settle, to append and to publish.
    metastore.interrupted_append(revoke.clone(), false).await;
    let before = metastore.data.contents("").await;
    let workspace = ScopedStorage::new(metastore.data.clone(), TENANT, WORKSPACE).unwrap();
    let ledger = || ledger_without_publisher(&metastore.data);
    let event = MetastoreEvent::new_scoped(&scope(), Uuid::new_v4().to_string(), sequence, revoke);
    for (answer, expected) in [
        (Some("permission denied"), "permission denied"),
        (Some("connection reset"), "connection reset"),
        (None, "indexed root"),
    ] {
        *metastore.data.probe_error.lock().unwrap() = answer;
        let refused = [
            ledger().append_event(&event).await.unwrap_err(),
            ledger().append_owned(&event).await.unwrap_err(),
            ledger().governance_mutation_view().await.unwrap_err(),
            ledger().recover_slots().await.unwrap_err(),
            ledger().repair_head().await.unwrap_err(),
            ledger().repair_slots("operator").await.unwrap_err(),
            publish_storage_governance_projection(&workspace)
                .await
                .unwrap_err(),
            publish_metastore_projection_set(&workspace, &ProjectionSet { files: vec![] }, 0)
                .await
                .unwrap_err(),
        ];
        for (number, error) in refused.iter().enumerate() {
            assert!(
                error.to_string().contains(expected),
                "{expected} {number}: {error}"
            );
        }
        assert_eq!(metastore.data.contents("").await, before, "{expected}");
    }
}

/// A ledger object that is older than the indexed root knows nothing of it.
#[tokio::test]
async fn a_ledger_object_notices_an_indexed_root_that_is_created_later() {
    let metastore = Metastore::ready().await;
    let root = metastore.indexed.get_raw(arco_indexed_state::HEAD).await;
    metastore
        .indexed
        .delete(arco_indexed_state::HEAD)
        .await
        .unwrap();
    let ledger = ledger_without_publisher(&metastore.data);
    let first = metastore.latest().await.0 + 1;
    let event = |sequence| {
        let entry = grant("bob", LifecycleState::Active);
        MetastoreEvent::new_scoped(&scope(), Uuid::new_v4().to_string(), sequence, entry)
    };
    ledger.append_owned(&event(first)).await.unwrap();
    metastore.restore_root(root.unwrap()).await;
    let before = metastore.data.contents("").await;
    for held in [&ledger, &ledger.clone()] {
        let error = held.append_owned(&event(first + 1)).await.unwrap_err();
        assert!(error.to_string().contains("indexed root"), "{error}");
    }
    assert_eq!(metastore.data.contents("").await, before);
}

/// The routes of a server without `ARCO_INDEXED_CATALOG`. The ledger has the
/// intent of the very revoke that the request asks for.
#[tokio::test]
async fn governance_routes_never_confirm_a_change_that_head_does_not_cover() {
    let metastore = Metastore::ready().await;
    metastore.principal("bob", LifecycleState::Active).await;
    let table = key("table");
    let select = |lifecycle_state| {
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: "select-bob".into(),
            object_id: table.clone(),
            object_type: "TABLE".into(),
            principal_id: "bob".into(),
            privilege: "SELECT".into(),
            owner: ADMIN.into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            identity_cut: None,
        })
    };
    metastore.append(select(LifecycleState::Active)).await;
    metastore
        .interrupted_append(select(LifecycleState::Deleted), false)
        .await;
    let mut config = metastore.config();
    config.indexed_catalog = None;
    config.unity_catalog.enabled = true;
    let server = Server::with_storage_backend(config, metastore.data.clone()).test_router();
    let before = metastore.unaudited_contents().await;
    let grants = format!("extensions/table-select-grants/{table}/bob");
    let location = json!({
        "location_id": "location", "name": "location", "url": "s3://bucket/path",
        "credential_id": "credential", "owner": ADMIN,
    });
    let credential = json!({
        "credential_id": "credential", "name": "credential", "cloud": "aws", "owner": ADMIN,
    });
    for (method, path, body) in [
        ("DELETE", grants.as_str(), Value::Null),
        ("PUT", grants.as_str(), Value::Null),
        ("POST", "external-locations", location),
        ("POST", "storage-credentials", credential),
        ("POST", "storage-governance/projection/republish", json!({})),
    ] {
        let path = format!("/api/2.1/unity-catalog/{path}");
        for attempt in ["request", "retry"] {
            let answer = send(&server, method, &path, ADMIN, "", body.clone()).await;
            let label = format!("{method} {path} {attempt}: {}", answer.raw);
            assert_eq!(answer.status, StatusCode::CONFLICT, "{label}");
            assert!(answer.raw.contains("indexed root"), "{label}");
            assert_eq!(metastore.unaudited_contents().await, before, "{label}");
        }
    }
}

#[tokio::test]
async fn a_bootstrap_of_an_indexed_metastore_must_be_published() {
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    metastore.bootstrap_ledger().await;
    // Interrupted before HEAD: nobody is admitted, also not the administrator.
    assert_eq!(metastore.position().await, None);
    let server = metastore.server().await;
    assert_unavailable(&create(&server, ADMIN, "k1", "sales").await);
    metastore.publish().await.unwrap();
    assert_eq!(
        create(&server, ADMIN, "k1", "sales").await.status,
        StatusCode::CREATED
    );
}

/// Without a publisher the first request finds the indexed root, and the run ends.
async fn assert_bootstrap_needs_a_publisher(metastore: &Metastore, recover: bool) {
    let before = metastore.data.contents("").await;
    metastore.data.take_counts();
    let ledger = ledger_without_publisher(&metastore.data);
    let error = run_bootstrap(&ledger, recover).await.unwrap_err();
    let one_request = Counts {
        head: 1,
        ..Counts::default()
    };
    assert_eq!(metastore.data.take_counts(), one_request);
    assert!(
        error.to_string().contains("ARCO_INDEXED_CATALOG"),
        "{error}"
    );
    assert_eq!(metastore.data.contents("").await, before);
    assert_eq!(metastore.position().await, None);
}

#[tokio::test]
async fn a_finished_bootstrap_is_not_reported_before_it_is_published() {
    for phase in ["committed", "events_committed", "not audited"] {
        let metastore = Metastore::provisioned().await;
        mark(&metastore.indexed).await;
        metastore.bootstrap_ledger().await;
        if phase != "committed" {
            // The state after a crash before the last write of the receipt.
            let ledger = format!("tenant={TENANT}/workspace={WORKSPACE}/");
            let mut contents = metastore.data.contents(&ledger).await;
            let mut changed = 0;
            for (path, bytes) in &mut contents {
                let text = String::from_utf8_lossy(bytes).into_owned();
                if path.contains("bootstrap") && text.contains(r#""phase":"committed""#) {
                    let earlier =
                        text.replacen(r#""phase":"committed""#, r#""phase":"events_committed""#, 1);
                    *bytes = Bytes::from(earlier.into_bytes());
                    changed += 1;
                }
            }
            assert_eq!(changed, 1, "one receipt");
            if phase == "not audited" {
                // An earlier crash, before the outcome of the run was recorded.
                let records = contents.len();
                contents.retain(|path, _| !path.contains("/decision-audit/v1/outcomes/"));
                assert_eq!(contents.len() + 1, records, "one outcome");
            }
            metastore.data.put_back(&ledger, &contents).await;
            assert!(metastore.ledger.bootstrap_unfinished().await.unwrap());
        }
        assert_bootstrap_needs_a_publisher(&metastore, true).await;

        run_bootstrap(&metastore.ledger, true).await.unwrap();
        let published = metastore.publish().await.unwrap();
        assert_eq!(
            metastore.position().await,
            Some((published.sequence, published.event_id))
        );
        let created = create(&metastore.server().await, ADMIN, "k1", "sales").await;
        assert_eq!(created.status, StatusCode::CREATED, "{phase}");
    }
}

#[tokio::test]
async fn a_first_bootstrap_without_a_publisher_writes_nothing() {
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    activate(&metastore.data).await;
    // The whole storage stays the same: no receipt, no audit attempt, no event.
    assert_bootstrap_needs_a_publisher(&metastore, false).await;
    run_bootstrap(&metastore.ledger, false).await.unwrap();
    metastore.publish().await.unwrap();
}

#[tokio::test]
async fn a_metastore_without_an_indexed_root_bootstraps_without_a_publisher() {
    let mut runs = Vec::new();
    for checked in [false, true] {
        let data = Arc::new(Backend::default());
        activate(&data).await;
        let mut ledger = ledger_without_publisher(&data);
        if !checked {
            ledger = ledger.published_by_caller();
        }
        let mut counts = Vec::new();
        for recover in [false, true] {
            data.take_counts();
            run_bootstrap(&ledger, recover).await.unwrap();
            counts.push(data.take_counts());
        }
        assert!(!ledger.bootstrap_unfinished().await.unwrap());
        println!("bootstrap and repeated run, checked {checked}: {counts:?}");
        runs.push(counts);
    }
    // A repeated run appends nothing, so it has only the check at the start.
    let (unchecked, checked) = (runs[0][1], runs[1][1]);
    assert_eq!(checked.head, unchecked.head + 1);
    assert_eq!(checked.get, unchecked.get);
    assert_eq!(checked.put, unchecked.put);
}

/// Rewrites the same 16 rows with `size` bytes of values in all, so that the
/// size alone decides how much longer HEAD gets.
async fn fill(engine: &Authority, round: u8, size: usize) {
    let mut txn = engine.begin_points().await.unwrap();
    for row in 0..16 {
        let bytes = size.saturating_sub(row * 2_000).min(2_000);
        let key = format!("fill/{row:02}");
        txn.put(&key, vec![round; bytes]).await.unwrap();
    }
    txn.publish().await.unwrap();
}

/// The first position makes HEAD longer. If it does not fit, the publisher packs.
#[tokio::test]
async fn a_full_head_is_packed_before_its_first_position() {
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    metastore.bootstrap_ledger().await;
    let root = format!("tenant={TENANT}/metastore={WORKSPACE}/indexed/");
    let packs = async || {
        let paths = metastore.engine().selected_pack_paths().await;
        paths.unwrap().1.len()
    };
    // Each commit is the largest one that does not pack, until one is limited by
    // the room in HEAD and not by the size of a command.
    let largest = 32_000;
    let mut limited = false;
    for round in 1..=8 {
        let before = metastore.data.contents(&root).await;
        let (mut fits, mut too_large) = (0, largest + 1);
        while too_large - fits > 1 {
            // The largest command first, because it fits in most rounds.
            let size = if too_large > largest {
                largest
            } else {
                usize::midpoint(fits, too_large)
            };
            fill(&metastore.engine(), round, size).await;
            if packs().await == 0 {
                fits = size;
            } else {
                too_large = size;
            }
            metastore.data.put_back(&root, &before).await;
        }
        fill(&metastore.engine(), round, fits).await;
        assert_eq!(packs().await, 0, "not even empty rows fit");
        limited = fits < largest;
        if limited {
            break;
        }
    }
    assert!(limited, "HEAD is not full");

    let published = metastore.publish().await.unwrap();
    assert_eq!(packs().await, 1);
    assert_eq!(
        metastore.position().await,
        Some((published.sequence, published.event_id))
    );
    assert_eq!(
        create(&metastore.server().await, ADMIN, "k1", "sales")
            .await
            .status,
        StatusCode::CREATED
    );
}

fn checkpoint_path(digest: &str) -> String {
    format!("tenant={TENANT}/workspace={WORKSPACE}{PERMISSION_CHECKPOINTS}{digest}.json")
}

/// Preserve valid JSON and the entire encoded length, but change the content.
fn changed_checkpoint(bytes: &[u8]) -> Bytes {
    let changed = std::str::from_utf8(bytes)
        .unwrap()
        .replace("padding", "changed");
    assert_ne!(bytes, changed.as_bytes());
    assert_eq!(bytes.len(), changed.len());
    Bytes::from(changed)
}

/// The old writer could publish a long prefix with no checkpoint. A request
/// must not perform the operator's backfill or replay the entire ledger.
#[tokio::test]
async fn a_long_legacy_position_requires_explicit_same_position_backfill() {
    let metastore = Metastore::ready().await;
    let created = create(&metastore.server().await, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    metastore.append_until(100).await;
    let latest = metastore.latest().await;
    let position = Permissions {
        sequence: latest.0,
        event_id: latest.1.clone(),
    };
    // Use the engine's legacy position-only CAS and canonical HEAD encoding.
    let txn = metastore.engine().begin_points().await.unwrap();
    txn.publish_permissions(position).await.0.unwrap();
    let txn = metastore.engine().begin_points().await.unwrap();
    assert!(txn.permission_checkpoint().is_none());
    let head = metastore.head_version().await;
    metastore.take_calls();
    let server = metastore.server().await;
    assert_refused(&server).await;
    let (data, registry) = metastore.take_calls();
    assert!(data.total() + registry.total() < 100);
    assert_eq!(data.put + data.list + registry.put + registry.list, 0);
    assert_eq!(metastore.head_version().await, head);

    let backfilled = metastore.publish().await.unwrap();
    assert_eq!((backfilled.sequence, backfilled.event_id), latest);
    assert_eq!(metastore.latest().await, latest);
    assert_eq!(metastore.position().await.unwrap(), latest);
    metastore.checkpoint_digest(&latest).await;
    let repaired = metastore.head_version().await;
    assert_ne!(repaired, head);
    for reader in [&server, &metastore.server().await] {
        assert_eq!(get(reader, ADMIN, "sales").await.raw, created.raw);
        assert_eq!(create(reader, ADMIN, "k0", "sales").await, created);
    }
    metastore.publish().await.unwrap();
    assert_eq!(metastore.head_version().await, repaired);
}

/// A lost PUT answer needs one read of exactly the proposed immutable object.
#[tokio::test]
async fn a_lost_checkpoint_answer_is_settled_by_bounded_readback() {
    let metastore = Metastore::ready().await;
    metastore.append_until(10).await;
    let latest = metastore.latest().await;
    let data = &metastore.data;
    *data.checkpoint_fault.lock().unwrap() = Some(CheckpointFault::LostAnswer);
    data.take_counts();
    let published = metastore.publish().await.unwrap();
    assert_eq!((published.sequence, published.event_id), latest);
    assert_eq!(data.take_counts().put, 2, "one checkpoint and one HEAD");
    let digest = metastore.checkpoint_digest(&latest).await;
    assert_eq!(data.take_checkpoint_read(), checkpoint_path(&digest));
    assert_eq!(metastore.latest().await, latest);
    let created = create(&metastore.server().await, ADMIN, "k", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
}

/// Neither an ambiguous checkpoint PUT nor a retry colliding with its orphan
/// may select the wrong bytes or repair the immutable object in place.
#[tokio::test]
async fn a_corrupt_checkpoint_collision_never_reaches_head() {
    let metastore = Metastore::ready().await;
    let head = metastore.head_version().await;
    let position = metastore.position().await;
    metastore.append_until(10).await;
    let data = &metastore.data;
    *data.checkpoint_fault.lock().unwrap() = Some(CheckpointFault::CorruptAndLoseAnswer);
    let mut orphan = None;
    for _ in 0..2 {
        data.take_counts();
        assert!(metastore.publish().await.is_err());
        assert_eq!(data.take_counts().put, 1, "must not attempt a HEAD write");
        let path = data.take_checkpoint_read();
        let meta = data.inner.head(&path).await.unwrap().unwrap();
        let stored = data.inner.get(&path).await.unwrap();
        assert_ne!(checkpoint_path(&hex::encode(Sha256::digest(stored))), path);
        let observed = (path, meta.version);
        assert_eq!(*orphan.get_or_insert_with(|| observed.clone()), observed);
        assert_eq!(metastore.head_version().await, head);
        assert_eq!(metastore.position().await, position);
    }
}

/// The original refused-create workload grows both history and live state.
#[tokio::test]
async fn refused_creates_are_bounded_even_as_live_grants_grow() {
    let metastore = Metastore::ready().await;
    let mut first = None;
    for entries in [10, 100, 1_000] {
        while metastore.latest().await.0 < entries {
            let id = format!("p{}", metastore.latest().await.0);
            let state = LifecycleState::Active;
            metastore.append_only(grant(&id, state)).await;
        }
        metastore.publish().await.unwrap();
        let server = metastore.server().await;
        let mut loads = Vec::new();
        let digest = metastore.checkpoint_digest(&metastore.latest().await).await;
        let size = metastore
            .data
            .inner
            .get(&checkpoint_path(&digest))
            .await
            .unwrap()
            .len();
        for load in ["cold", "same position", "one more entry"] {
            if load == "one more entry" {
                metastore.data.take_counts();
                metastore.data.steps.take();
                metastore
                    .append_only(grant("one", LifecycleState::Active))
                    .await;
                println!(
                    "{entries} entries, append one: {:?} in {} steps",
                    metastore.data.take_counts(),
                    metastore.data.steps.take()
                );
                metastore.registry.take_counts();
                metastore.publish().await.unwrap();
                println!(
                    "{entries} entries, publish one (data, registry): {:?} {:?} in {} steps",
                    metastore.data.take_counts(),
                    metastore.registry.take_counts(),
                    metastore.data.steps.take()
                );
            }
            metastore.data.take_counts();
            metastore.data.steps.take();
            metastore.registry.take_counts();
            let answer = create(&server, "stranger", "k", "sales").await;
            assert_eq!(answer.status, StatusCode::FORBIDDEN);
            let counts = metastore.data.take_counts();
            let external = metastore.registry.take_counts();
            println!(
                "{entries} entries ({size} bytes), denied {load} (data, registry): {counts:?} {external:?} in {} steps",
                metastore.data.steps.take()
            );
            loads.push(counts.total() + external.total());
        }
        assert!(loads[0] <= 30);
        assert_eq!(*first.get_or_insert_with(|| loads.clone()), loads);
        // The place, event and intent of the known entry and of the new one.
        assert_eq!(loads[2] - loads[1], 6);
    }
}

/// Pause the response that carries the old grant while a different writer
/// publishes the revoke. The older proof must never disclose the saved result.
#[tokio::test]
async fn revocation_during_checkpoint_refresh_prevents_disclosure() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    let initial = create(&metastore.server().await, "bob", "k", "sales").await;
    assert_eq!(initial.status, StatusCode::CREATED);
    let server = metastore.server().await;
    let (arrived, reached) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    *metastore.data.after_checkpoint.lock().unwrap() = Some(Pause { arrived, release });
    let replay = create(&server, "bob", "k", "sales");
    tokio::pin!(replay);
    tokio::select! {
        reached = reached => reached.unwrap(),
        answer = &mut replay => panic!("expected a cold checkpoint read: {answer:?}"),
    }
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let final_head = metastore.head_version().await;
    resume.send(()).unwrap();
    let answer = replay.await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN);
    assert!(!answer.raw.contains(initial.body["id"].as_str().unwrap()));
    assert_eq!(metastore.head_version().await, final_head);
    assert_eq!(get(&server, ADMIN, "sales").await.raw, initial.raw);
}

/// Even a valid checkpoint cannot cover a missing anchor or a hole after it.
#[tokio::test]
async fn a_missing_checkpoint_anchor_or_interior_tail_slot_refuses_access() {
    let metastore = Metastore::ready().await;
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    let anchor = metastore.latest().await;
    metastore.append_until(13).await;
    let middle = metastore.latest().await;
    metastore.append_until(18).await;
    metastore.publish().await.unwrap();
    let initial = create(&metastore.server().await, ADMIN, "k0", "sales").await;
    assert_eq!(initial.status, StatusCode::CREATED);
    for (_, id) in [anchor, middle] {
        let path = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/metastore/{id}.json");
        let bytes = metastore.data.inner.get(&path).await.unwrap();
        metastore.data.inner.delete(&path).await.unwrap();
        assert_refused(&metastore.server().await).await;
        metastore
            .data
            .inner
            .put(&path, bytes, WritePrecondition::DoesNotExist)
            .await
            .unwrap();
    }
    assert_eq!(
        get(&metastore.server().await, ADMIN, "sales").await.raw,
        initial.raw
    );
}

/// Only the length of the ledger changes. Each cold request has its own server
/// and reads a real catalog. Include the external registry and every probe.
#[tokio::test]
async fn only_later_entries_are_read_after_a_change() {
    let mut first_open = None;
    let mut first_cold = None;
    for entries in [10, 100, 1_000] {
        let metastore = Metastore::ready().await;
        let created = create(&metastore.server().await, ADMIN, "k", "sales").await;
        assert_eq!(created.status, StatusCode::CREATED);
        metastore.append_until(entries).await;
        metastore.publish().await.unwrap();
        let digest = metastore.checkpoint_digest(&metastore.latest().await).await;
        let checkpoint = metastore
            .data
            .inner
            .get(&checkpoint_path(&digest))
            .await
            .unwrap();
        assert!(
            checkpoint.len() <= 16 * 1024,
            "checkpoint grew with history"
        );

        metastore.take_calls();
        let server = metastore.server().await;
        let opened = metastore.take_calls();
        assert_eq!(*first_open.get_or_insert(opened), opened);
        metastore.data.steps.take();
        let cold = get(&server, ADMIN, "sales").await;
        assert_eq!(cold.status, StatusCode::OK);
        assert_eq!(cold.raw, created.raw);
        let calls = metastore.take_calls();
        let steps = metastore.data.steps.take();
        println!(
            "{entries} entries ({} bytes), open {opened:?}, cold get {calls:?} in {steps} steps",
            checkpoint.len()
        );
        assert_eq!(*first_cold.get_or_insert(calls), calls);
        let (data, registry) = calls;
        assert!(data.total() + registry.total() <= 37 && steps <= 29);
        assert_eq!(data.put + data.list + registry.put + registry.list, 0);
        assert!(registry.get_with_meta >= 1);

        assert_eq!(get(&server, ADMIN, "sales").await, cold);
        let (warm, external) = metastore.take_calls();
        assert_eq!(warm.total() + external.total(), 8);
        assert_eq!(create(&server, ADMIN, "k", "sales").await, created);
        let (replay, registry) = metastore.take_calls();
        assert_eq!(replay.total() + registry.total(), 8);
        let new = create(&server, ADMIN, "next", "next").await;
        assert_eq!(new.status, StatusCode::CREATED);
        let (write, registry) = metastore.take_calls();
        assert_eq!(write.total() + registry.total(), 11);

        metastore
            .create_catalog_grant("one", LifecycleState::Active)
            .await;
        metastore.take_calls();
        assert_eq!(get(&server, ADMIN, "sales").await, cold);
        let (advanced, registry) = metastore.take_calls();
        assert_eq!(registry, external);
        // Place, event and intent of both the known and new entries.
        assert_eq!(advanced.reads(), warm.reads() + 6);
        assert_eq!(advanced.total(), warm.total() + 6);
        assert_eq!(get(&server, ADMIN, "sales").await, cold);
        assert_eq!(metastore.take_calls(), (warm, external));
    }
}

/// At the limit the old checkpoint plus all eight later entries is sufficient.
/// The ninth entry must be covered by a new checkpoint.
#[tokio::test]
async fn permission_checkpoints_cover_at_most_eight_later_entries() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    let base = metastore.latest().await;
    let digest = metastore.checkpoint_digest(&base).await;
    let warm = metastore.server().await;
    let other = create(&warm, ADMIN, "admin", "other").await;
    assert_eq!(other.status, StatusCode::CREATED);
    let created = create(&warm, "bob", "k", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let behind = metastore.server().await;
    assert_eq!(create(&behind, "bob", "k", "sales").await, created);

    // The last entry in the tail is a revoke. Omitting it would replay a receipt.
    metastore.append_until(17).await;
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    assert_eq!(metastore.checkpoint_digest(&base).await, digest);
    for (server, cold) in [(&warm, false), (&metastore.server().await, true)] {
        metastore.take_calls();
        assert_eq!(get(server, ADMIN, "other").await.raw, other.raw);
        let (data, registry) = metastore.take_calls();
        let calls = data.total() + registry.total();
        if cold {
            assert!(calls <= 37 + 8 * 3);
        } else {
            // The known slot and eight later slots, three reads apiece.
            assert_eq!(calls, 8 + 9 * 3);
        }
        let denied = create(server, "bob", "k", "sales").await;
        assert_eq!(denied.status, StatusCode::FORBIDDEN);
    }

    metastore
        .create_catalog_grant("bob", LifecycleState::Active)
        .await;
    let latest = metastore.latest().await;
    assert_eq!(latest.0, 19);
    let next = metastore.checkpoint_digest(&latest).await;
    assert_ne!(next, digest);
    // A nine-entry jump cannot silently replay an unbounded suffix from cache.
    let path = checkpoint_path(&next);
    let bytes = metastore.data.inner.get(&path).await.unwrap();
    metastore.data.inner.delete(&path).await.unwrap();
    // The up-to-date reader proves the rollover from its own verified state.
    // It needs only the old and new ledger slots, even with no object available.
    metastore.take_calls();
    assert_eq!(get(&warm, ADMIN, "other").await.raw, other.raw);
    let (data, registry) = metastore.take_calls();
    assert_eq!(data.total() + registry.total(), 8 + 6);
    assert_unavailable(&create(&behind, "bob", "k", "sales").await);
    metastore
        .data
        .inner
        .put(&path, bytes, WritePrecondition::None)
        .await
        .unwrap();
    assert_eq!(create(&behind, "bob", "k", "sales").await, created);
}

/// When the anchor is immediately after a warm view, even a full tail
/// cannot justify an extra GET of the checkpoint.
#[tokio::test]
async fn adjacent_checkpoint_and_full_tail_never_cost_more_than_direct_refresh() {
    let metastore = Metastore::ready().await;
    metastore.append_until(9).await;
    metastore.publish().await.unwrap();
    let warm = metastore.server().await;
    let created = create(&warm, ADMIN, "k", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    metastore.append_until(18).await;
    metastore.publish().await.unwrap();
    metastore.data.checkpoint_reads.lock().unwrap().clear();
    metastore.take_calls();
    assert_eq!(get(&warm, ADMIN, "sales").await.raw, created.raw);
    let (data, registry) = metastore.take_calls();
    assert_eq!(data.total() + registry.total(), 8 + 10 * 3);
    assert!(metastore.data.checkpoint_reads.lock().unwrap().is_empty());
}

/// A cancelled proof must be checked even when a checkpoint supersedes it.
/// Reuse that work if it closes the gap up to the anchor.
#[tokio::test]
async fn pending_witness_does_not_add_a_checkpoint_read_to_warm_refresh() {
    let metastore = Metastore::ready().await;
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    metastore.append_until(17).await;
    metastore.publish().await.unwrap();
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    metastore.append_until(18).await;
    metastore.publish().await.unwrap();
    let (pinned, _hold) = metastore.data.pause_after_pin();
    tokio::select! {
        reached = pinned => reached.unwrap(),
        answer = get(&server, ADMIN, "sales") => panic!("unexpected answer: {answer:?}"),
    }
    metastore.append_until(19).await;
    metastore.publish().await.unwrap();
    metastore.append_until(26).await;
    metastore.publish().await.unwrap();
    metastore.data.checkpoint_reads.lock().unwrap().clear();
    metastore.take_calls();
    assert_eq!(get(&server, ADMIN, "sales").await.raw, created.raw);
    let (data, registry) = metastore.take_calls();
    assert_eq!(data.total() + registry.total(), 8 + 10 * 3);
    assert!(metastore.data.checkpoint_reads.lock().unwrap().is_empty());
}

/// A revoke inside a large jump must survive checkpoint creation, cache
/// replacement and a new server. Neither a replay nor a new create may succeed.
#[tokio::test]
async fn a_revoke_inside_a_checkpoint_survives_a_large_jump_and_restart() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    let warm = metastore.server().await;
    let other = create(&warm, ADMIN, "other", "other").await;
    assert_eq!(other.status, StatusCode::CREATED);
    let created = create(&warm, "bob", "k", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    metastore
        .append_only(grant("bob", LifecycleState::Deleted))
        .await;
    metastore.append_until(100).await;
    metastore.publish().await.unwrap();
    let head = metastore.head_version().await;
    for (server, limit) in [(&warm, 15), (&metastore.server().await, 30)] {
        metastore.take_calls();
        let denied = create(server, "bob", "k", "sales").await;
        assert_eq!(denied.status, StatusCode::FORBIDDEN);
        let (data, registry) = metastore.take_calls();
        // Warm: one checkpoint and two slots in addition to normal admission.
        assert!(data.total() + registry.total() <= limit);
        assert_eq!(data.list + registry.list, 0);
        let new = create(server, "bob", "new", "new").await;
        assert_eq!(new.status, StatusCode::FORBIDDEN);
        // Show that the checkpoint is usable and the denial is specific to Bob.
        assert_eq!(get(server, ADMIN, "other").await.raw, other.raw);
    }
    assert_eq!(metastore.head_version().await, head);
}

/// Keep all original ledger entries available. A reader that falls back to
/// replay on checkpoint damage would wrongly authorize the administrator.
#[tokio::test]
async fn a_missing_damaged_or_oversized_permission_checkpoint_fails_closed() {
    let metastore = Metastore::ready().await;
    metastore.append_until(100).await;
    metastore.publish().await.unwrap();
    let created = create(&metastore.server().await, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let digest = metastore.checkpoint_digest(&metastore.latest().await).await;
    let path = checkpoint_path(&digest);
    let bytes = metastore.data.inner.get(&path).await.unwrap();
    let head = metastore.head_version().await;
    let mut oversized = bytes.to_vec();
    oversized.push(b' ');
    let mut beyond_limit = bytes.to_vec();
    beyond_limit.resize(1_048_577, b' ');
    for damaged in [
        None,
        Some(changed_checkpoint(&bytes)),
        Some(Bytes::from(oversized)),
        Some(Bytes::from(beyond_limit)),
    ] {
        if let Some(damaged) = damaged {
            metastore
                .data
                .inner
                .put(&path, damaged, WritePrecondition::None)
                .await
                .unwrap();
        } else {
            metastore.data.inner.delete(&path).await.unwrap();
        }
        let server = metastore.server().await;
        metastore.take_calls();
        assert_refused(&server).await;
        let (data, registry) = metastore.take_calls();
        assert!(data.total() + registry.total() <= 3 * 54);
        assert_eq!(data.put + data.list + registry.put + registry.list, 0);
        assert_eq!(metastore.head_version().await, head);
    }
    metastore
        .data
        .inner
        .put(&path, bytes, WritePrecondition::None)
        .await
        .unwrap();
    assert_eq!(
        get(&metastore.server().await, ADMIN, "sales").await.raw,
        created.raw
    );
}

/// A matching digest is insufficient. Even when HEAD selects an intact object
/// of the right size and position, all three scope components must match.
#[tokio::test]
async fn a_permission_checkpoint_from_another_scope_fails_closed() {
    let metastore = Metastore::ready().await;
    metastore.append_until(10).await;
    metastore.publish().await.unwrap();
    let created = create(&metastore.server().await, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let position = metastore.latest().await;
    let digest = metastore.checkpoint_digest(&position).await;
    let path = checkpoint_path(&digest);
    let bytes = metastore.data.inner.get(&path).await.unwrap();
    let original = std::str::from_utf8(&bytes).unwrap();
    let head = metastore
        .indexed
        .get_raw(arco_indexed_state::HEAD)
        .await
        .unwrap();
    let start = head
        .windows(digest.len())
        .position(|window| window == digest.as_bytes())
        .unwrap();
    for (field, value, other) in [
        ("tenant_id", TENANT, "else"),
        ("workspace_id", WORKSPACE, "alternate"),
        ("metastore_id", WORKSPACE, "alternate"),
    ] {
        let foreign = original.replacen(
            &format!(r#""{field}":"{value}""#),
            &format!(r#""{field}":"{other}""#),
            1,
        );
        assert_ne!(original, foreign);
        assert_eq!(original.len(), foreign.len());
        let replacement = hex::encode(Sha256::digest(foreign.as_bytes()));
        metastore
            .data
            .inner
            .put(
                &checkpoint_path(&replacement),
                Bytes::from(foreign),
                WritePrecondition::None,
            )
            .await
            .unwrap();
        // Only change the fixed-width digest, preserving HEAD framing and pages.
        let mut selected = head.to_vec();
        selected
            .get_mut(start..start + digest.len())
            .unwrap()
            .copy_from_slice(replacement.as_bytes());
        metastore.restore_root(Bytes::from(selected)).await;
        assert_eq!(metastore.checkpoint_digest(&position).await, replacement);
        assert_refused(&metastore.server().await).await;
    }
}

#[tokio::test]
async fn one_key_sent_to_two_servers_at_once_creates_one_catalog() {
    assert_peer_replay(Fault::Delay).await;
}

/// The peer consumed the first request's base version. Proving that this
/// attempt lost must lead to a fresh receipt lookup, never a third PUT.
#[tokio::test]
async fn an_ambiguous_loser_replays_the_peer_that_published_the_same_key() {
    assert_peer_replay(Fault::NotLandedAfter).await;
}

async fn assert_peer_replay(fault: impl FnOnce(Pause) -> Fault) {
    let metastore = Metastore::ready().await;
    let (first, second) = (metastore.server().await, metastore.server().await);
    metastore.data.take_counts();
    let (reached, resume) = metastore.data.arm_paused(fault);
    let task = tokio::spawn(async move { create(&first, ADMIN, "k1", "sales").await });
    reached.await.unwrap();
    let winner = create(&second, ADMIN, "k1", "sales").await;
    assert_eq!(winner.status, StatusCode::CREATED);
    let head = metastore.head_version().await;
    resume.send(()).unwrap();
    let other = task.await.unwrap();
    assert_eq!(other.status, StatusCode::CREATED, "{}", other.body);
    assert_eq!(other.raw, winner.raw);
    assert_eq!(metastore.data.take_counts().put, 2);
    assert_eq!(metastore.head_version().await, head);
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// A running server checks the allocation record and the bucket's own claim
/// again for each request.
#[tokio::test]
async fn a_running_server_refuses_a_replaced_or_removed_claim() {
    let metastore = Metastore::ready().await;
    let other = Metastore::provisioned().await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let head = metastore.head_version().await;
    for (backend, foreign, name) in [
        (&metastore.registry, &other.registry, ALLOCATION_RECORD),
        (&metastore.data, &other.data, IDENTITY_CLAIM),
    ] {
        let path = backend
            .objects("")
            .await
            .into_keys()
            .find(|path| path.ends_with(name))
            .unwrap();
        let original = backend.inner.get(&path).await.unwrap();
        let replacement = foreign.inner.get(&path).await.unwrap();
        assert_ne!(original, replacement);
        for stored in [None, Some(replacement)] {
            backend.inner.delete(&path).await.unwrap();
            let state = stored.is_some();
            if let Some(bytes) = stored {
                let put = backend.inner.put(&path, bytes, WritePrecondition::None);
                put.await.unwrap();
            }
            for answer in [
                get(&server, ADMIN, "sales").await,
                create(&server, ADMIN, "k1", "sales").await,
                create(&server, ADMIN, "k2", "new").await,
            ] {
                assert!(
                    answer.status.is_server_error(),
                    "{name}, replaced {state}: {} {}",
                    answer.status,
                    answer.body
                );
            }
            assert_eq!(metastore.head_version().await, head);
        }
        let put = backend.inner.put(&path, original, WritePrecondition::None);
        put.await.unwrap();
        assert_eq!(get(&server, ADMIN, "sales").await.body, created.body);
    }
}

#[tokio::test]
async fn a_running_server_refuses_a_root_of_another_allocation() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    for other in metastore.other_allocations() {
        let original = metastore.replace_root(other).await;
        let head = metastore.head_version().await;
        for answer in [
            get(&server, ADMIN, "sales").await,
            create(&server, ADMIN, "k1", "sales").await,
            create(&server, ADMIN, "k2", "new").await,
        ] {
            assert!(
                answer.status.is_server_error(),
                "{other:?}: {} {}",
                answer.status,
                answer.body
            );
        }
        assert!(metastore.open(metastore.config()).await.is_err());
        assert_eq!(metastore.head_version().await, head);
        metastore.restore_root(original).await;
        assert_eq!(get(&server, ADMIN, "sales").await.body, created.body);
    }
}

#[tokio::test]
async fn a_lost_answer_is_not_settled_by_a_root_of_another_allocation() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    for (number, other) in metastore.other_allocations().into_iter().enumerate() {
        let (label, name) = (format!("k{number}"), format!("c{number}"));
        let (reached, resume) = metastore.data.arm_paused(Fault::LostAnswerAfter);
        let task = tokio::spawn({
            let (server, label, name) = (server.clone(), label.clone(), name.clone());
            async move { create(&server, ADMIN, &label, &name).await }
        });
        reached.await.unwrap();
        let landed = metastore.replace_root(other).await;
        let head = metastore.head_version().await;
        resume.send(()).unwrap();
        let unknown = task.await.unwrap();
        assert_eq!(unknown.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unknown.body["code"], "CATALOG_AUTHORITY_UNKNOWN_OUTCOME");
        assert_eq!(metastore.head_version().await, head);
        metastore.restore_root(landed).await;
        let replayed = create(&server, ADMIN, &label, &name).await;
        assert_eq!(replayed.status, StatusCode::CREATED, "{}", replayed.body);
        assert_eq!(metastore.selected().await.0.len(), number + 1);
    }
}

#[tokio::test]
async fn readiness_does_not_return_the_storage_error() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let ready = send(&server, "GET", "/ready", ADMIN, "", Value::Null).await;
    assert_eq!(ready.status, StatusCode::OK);
    metastore.data.fail_readiness.store(true, Ordering::Relaxed);
    let failed = send(&server, "GET", "/ready", ADMIN, "", Value::Null).await;
    assert_eq!(failed.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(failed.body["message"], "storage check failed");
}

/// A binding that is set but unusable must not start the default catalog.
#[test]
fn the_server_does_not_start_with_an_unusable_binding_value() {
    for value in [&b""[..], b" \n", b"{}", b"\xff"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_arco-api"))
            .env("ARCO_ENVIRONMENT", "prod")
            .env("ARCO_API_PUBLIC", "false")
            .env("ARCO_INDEXED_CATALOG", std::ffi::OsStr::from_bytes(value))
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{value:?} started");
        assert!(
            stderr.contains("ARCO_INDEXED_CATALOG"),
            "{value:?}: {stderr}"
        );
    }
}

#[tokio::test]
async fn a_key_belongs_to_one_caller_and_one_body() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    let head = metastore.head_version().await;
    let conflict = create(&server, ADMIN, "k1", "other").await;
    assert_eq!(conflict.status, StatusCode::PRECONDITION_FAILED);
    let id = created.body["id"].as_str().unwrap();
    assert!(!conflict.body.to_string().contains(id));
    // The same key of another caller is another request. It neither finds the
    // first result nor is stopped by it.
    let taken = create(&server, "bob", "k1", "sales").await;
    assert_eq!(taken.status, StatusCode::CONFLICT, "{}", taken.body);
    assert_eq!(metastore.head_version().await, head);
    let other = create(&server, "bob", "k1", "other").await;
    assert_eq!(other.status, StatusCode::CREATED, "{}", other.body);
    assert_eq!(metastore.selected().await.1, 2);
    for (who, name, first) in [(ADMIN, "sales", created), ("bob", "other", other)] {
        assert_eq!(create(&server, who, "k1", name).await, first);
    }
}

#[tokio::test]
async fn visibility_follows_the_current_guard() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k1", "sales").await;
    let id = created.body["id"].as_str().unwrap();
    let absent = get(&server, "bob", "ghost").await;
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    let is_absent = |answer: Answer| {
        assert_eq!(answer.without("sales"), absent.without("ghost"));
    };
    is_absent(get(&server, "bob", "sales").await);
    metastore.set_guard(id, Some(("bob", "active"))).await;
    assert_eq!(get(&server, "bob", "sales").await.raw, created.raw);
    // The row still names the first owner, which gives no access to anyone.
    for guard in [Some(("bob", "dropped")), Some(("bob", "released")), None] {
        metastore.set_guard(id, guard).await;
        for who in [ADMIN, "bob"] {
            is_absent(get(&server, who, "sales").await);
        }
        metastore.set_guard(id, Some(("bob", "active"))).await;
    }
    assert_eq!(get(&server, "bob", "sales").await.raw, created.raw);
}

/// The request pinned a packed root with an active guard. Its final check must
/// compare the selected HEAD with that pin before exposing the catalog.
#[tokio::test]
async fn a_packed_get_rechecks_a_guard_released_after_its_pin() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, "bob", "k1", "sales").await;
    let id = created.body["id"].as_str().unwrap();
    metastore.engine().pack().await.unwrap();
    let absent = get(&server, "bob", "ghost").await;
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    let (pinned, resume) = metastore.data.pause_after_pin();
    let request = get(&server, "bob", "sales");
    tokio::pin!(request);
    tokio::select! {
        reached = pinned => reached.unwrap(),
        answer = &mut request => panic!("skipped permission load: {answer:?}"),
    }
    metastore.set_guard(id, Some(("bob", "released"))).await;
    resume.send(()).unwrap();
    let answer = request.await;
    assert_eq!(answer.without("sales"), absent.without("ghost"));
}

#[tokio::test]
async fn a_replay_without_visibility_returns_only_committed_status() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let created = create(&server, "bob", "k1", "sales").await;
    let id = created.body["id"].as_str().unwrap();
    for guard in [Some(("bob", "released")), None, Some((ADMIN, "active"))] {
        metastore.set_guard(id, guard).await;
        let head = metastore.head_version().await;
        assert_eq!(
            get(&server, "bob", "sales").await.status,
            StatusCode::NOT_FOUND
        );
        let replay = create(&server, "bob", "k1", "sales").await;
        assert_eq!(replay.status, StatusCode::CREATED);
        assert_eq!(
            replay.body,
            json!({"status": "committed", "replayed": true})
        );
        assert_eq!(metastore.head_version().await, head);
        metastore.set_guard(id, Some(("bob", "active"))).await;
        assert_eq!(create(&server, "bob", "k1", "sales").await, created);
    }
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
}

/// Visibility of today's namesake must never authorize the original body.
#[tokio::test]
async fn a_reused_name_cannot_restore_visibility_of_the_original_catalog() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let first = create(&server, ADMIN, "k0", "first").await;
    assert_eq!(first.status, StatusCode::CREATED);
    let engine = metastore.engine();
    let earlier = engine.capture_current().await.unwrap().token().clone();
    let original = create(&server, "bob", "k1", "sales").await;
    let id = original.body["id"].as_str().unwrap();
    metastore.set_guard(id, Some(("bob", "released"))).await;
    let restore = engine.begin_restore(&earlier).await.unwrap();
    restore.publish().await.unwrap();
    let replacement = create(&server, "bob", "k2", "sales").await;
    assert_eq!(replacement.status, StatusCode::CREATED);
    assert_ne!(original.body["id"], replacement.body["id"]);
    assert_eq!(get(&server, "bob", "sales").await.raw, replacement.raw);
    let head = metastore.head_version().await;
    let replay = create(&server, "bob", "k1", "sales").await;
    assert_eq!(replay.status, StatusCode::CREATED);
    assert_eq!(
        replay.body,
        json!({"status": "committed", "replayed": true})
    );
    assert_eq!(metastore.head_version().await, head);
}

/// A restore puts the catalog tree back. Guards, receipts and audit rows stay.
#[tokio::test]
async fn an_earlier_catalog_tree_keeps_current_owners_and_results() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let first = create(&server, ADMIN, "k1", "first").await;
    let engine = metastore.engine();
    let earlier = engine.capture_current().await.unwrap().token().clone();
    let second = create(&server, "bob", "k2", "second").await;
    assert_eq!(second.status, StatusCode::CREATED, "{}", second.body);
    let id = first.body["id"].as_str().unwrap();
    metastore.set_guard(id, Some(("bob", "active"))).await;

    let restore = engine.begin_restore(&earlier).await.unwrap();
    restore.publish().await.unwrap();
    let head = metastore.head_version().await;
    for server in [server, metastore.server().await] {
        // The row is the old one and the owner is the current one.
        assert_eq!(get(&server, "bob", "first").await.raw, first.raw);
        for who in [ADMIN, "bob"] {
            let gone = get(&server, who, "second").await;
            assert_eq!(gone.status, StatusCode::NOT_FOUND);
        }
        assert_eq!(create(&server, "bob", "k2", "second").await, second);
        assert_eq!(create(&server, ADMIN, "k1", "first").await, first);
    }
    assert_eq!(metastore.head_version().await, head, "a replay wrote");
    let (audit, receipts) = metastore.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));

    // The next record names the new restore generation.
    let third = create(&metastore.server().await, "bob", "k3", "second").await;
    assert_eq!(third.status, StatusCode::CREATED, "{}", third.body);
    let (audit, _) = metastore.selected().await;
    let generations: Vec<_> = audit.iter().map(|row| &row["restore_generation"]).collect();
    assert_eq!(generations, [0, 0, 1]);
}

#[tokio::test]
async fn concurrent_creates_have_one_winner_per_name() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let race =
        |names: [&'static str; 4]| {
            let server = &server;
            futures::future::join_all(names.into_iter().enumerate().map(
                move |(i, name)| async move {
                    create(server, ADMIN, &format!("{name}-{i}"), name).await
                },
            ))
        };
    let same = race(["sales"; 4]).await;
    let count = |answers: &[Answer], status| answers.iter().filter(|a| a.status == status).count();
    assert_eq!(count(&same, StatusCode::CREATED), 1);
    assert_eq!(count(&same, StatusCode::CONFLICT), 3);

    let names = ["a", "b", "c", "d"];
    for (answer, name) in race(names).await.iter().zip(names) {
        let expected = if answer.status == StatusCode::CREATED {
            StatusCode::OK
        } else {
            assert!(answer.retry_after, "{} {}", answer.status, answer.body);
            StatusCode::NOT_FOUND
        };
        assert_eq!(get(&server, ADMIN, name).await.status, expected);
    }
}

#[tokio::test]
async fn hidden_and_absent_catalogs_give_the_same_answer() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    create(&server, ADMIN, "k1", "hidden").await;
    assert_eq!(
        create(&server, "bob", "k1b", "mine").await.status,
        StatusCode::CREATED
    );
    assert_eq!(get(&server, "bob", "mine").await.status, StatusCode::OK);
    assert_eq!(get(&server, ADMIN, "mine").await.status, StatusCode::OK);

    let hidden = get(&server, "bob", "hidden").await;
    let absent = get(&server, "bob", "absent").await;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    assert_eq!(hidden.without("hidden"), absent.without("absent"));

    // Both from the same cache state. In HEAD every page is in one object. Once
    // the pages are packed, only the hidden catalog has a row and a guard to read.
    for state in ["in HEAD", "packed"] {
        if state == "packed" {
            metastore.engine().pack().await.unwrap();
        }
        let mut calls = Vec::new();
        for name in ["hidden", "absent"] {
            let server = metastore.server().await;
            metastore.data.take_counts();
            metastore.registry.take_counts();
            let answer = get(&server, "bob", name).await;
            assert_eq!(answer.without(name), absent.without("absent"));
            calls.push((
                metastore.data.take_counts(),
                metastore.registry.take_counts(),
            ));
        }
        println!("{state}, hidden and absent (data, registry): {calls:?}");
        if state == "in HEAD" {
            assert_eq!(calls[0], calls[1]);
        }
    }
}

#[tokio::test]
async fn full_history_refuses_new_creates_and_still_serves_existing_ones() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let first = create(&server, ADMIN, "k0", "c0").await;
    assert_eq!(first.status, StatusCode::CREATED);

    // Takes 15 of the 16 places for packs. The server itself fills the last one.
    let engine = Authority::new(metastore.indexed.clone(), metastore.allocation());
    for number in 0..15_u8 {
        let mut txn = engine.begin_points().await.unwrap();
        txn.put("seed", vec![number]).await.unwrap();
        txn.publish().await.unwrap();
        engine.pack().await.unwrap();
    }
    assert_eq!(engine.selected_pack_paths().await.unwrap().1.len(), 15);
    let mut created = 1;
    let refused = loop {
        let (label, name) = (format!("k{created}"), format!("c{created}"));
        let answer = create(&server, ADMIN, &label, &name).await;
        if answer.status != StatusCode::CREATED {
            break answer;
        }
        created += 1;
        assert!(created <= 17, "at most two times eight unpacked revisions");
    };
    println!("creates with one free place: {}", created - 1);
    assert_eq!(engine.selected_pack_paths().await.unwrap().1.len(), 16);
    assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        refused.body["code"],
        "CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE"
    );
    assert!(refused.retry_after);
    let refused_name = format!("c{created}");
    assert_eq!(metastore.selected().await.0.len(), created);
    assert_eq!(get(&server, ADMIN, "c0").await.status, StatusCode::OK);
    assert_eq!(
        get(&server, ADMIN, &refused_name).await.status,
        StatusCode::NOT_FOUND
    );
    let head = metastore.head_version().await;
    let replayed = create(&server, ADMIN, "k0", "c0").await;
    assert_eq!(replayed.status, StatusCode::CREATED);
    assert_eq!(replayed.body, first.body);
    assert_eq!(metastore.head_version().await, head);

    // A checkpoint frees the places. The refused request then succeeds unchanged,
    // and the result of an old one is still known.
    engine.checkpoint().await.unwrap();
    let retried = create(&server, ADMIN, &format!("k{created}"), &refused_name).await;
    assert_eq!(retried.status, StatusCode::CREATED, "{}", retried.body);
    for server in [&server, &metastore.server().await] {
        let replayed = create(server, ADMIN, "k0", "c0").await;
        assert_eq!(
            (replayed.status, &replayed.body),
            (StatusCode::CREATED, &first.body)
        );
        assert_eq!(metastore.selected().await.0.len(), created + 1);
    }
}

#[tokio::test]
async fn missing_history_is_never_reported_as_an_absent_catalog() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let engine = Authority::new(metastore.indexed.clone(), metastore.allocation());
    let names: Vec<_> = (0..40).map(|number| format!("c{number}")).collect();
    for (number, name) in names.iter().enumerate() {
        let created = create(&server, ADMIN, &format!("k{number}"), name).await;
        assert_eq!(created.status, StatusCode::CREATED);
        if number == names.len() - 2 {
            engine.pack_with_checkpoint().await.unwrap();
        }
    }
    // The last create is in HEAD with both root pages. The rest is in packs.
    for pack in engine.selected_pack_paths().await.unwrap().1 {
        metastore.indexed.delete(&pack).await.unwrap();
    }
    let fresh = Authority::new(metastore.indexed.clone(), metastore.allocation());
    fresh.verify_current_root().await.unwrap();
    let head = metastore.head_version().await;
    let (reader, writer) = (metastore.server().await, metastore.server().await);
    let mut damaged = (0, 0);
    for (number, name) in names.iter().enumerate() {
        let answer = get(&reader, ADMIN, name).await;
        assert_ne!(answer.status, StatusCode::NOT_FOUND, "{name}");
        damaged.0 += usize::from(answer.status.is_server_error());
        // A new request for a taken name must not find that name free.
        let label = format!("again-{number}");
        let answer = create(&writer, ADMIN, &label, name).await;
        assert!(
            answer.status == StatusCode::CONFLICT || answer.status.is_server_error(),
            "{name}: {}",
            answer.status
        );
        damaged.1 += usize::from(answer.status.is_server_error());
    }
    assert!(damaged.0 > 0 && damaged.1 > 0, "{damaged:?}");
    assert_eq!(metastore.head_version().await, head);
}

#[tokio::test]
async fn every_other_route_is_refused_without_touching_storage() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    metastore.data.take_counts();
    for (method, path) in [
        ("GET", "/api/v1/catalogs"),
        ("DELETE", "/api/v1/catalogs/sales"),
        ("GET", "/api/v1/catalog/inventory"),
        ("POST", "/api/v1/catalogs/sales/schemas"),
        ("GET", "/api/v1/catalogs/sales/schemas"),
        ("POST", "/api/v1/namespaces"),
        ("GET", "/api/v1/namespaces/default/tables"),
        ("POST", "/api/v1/namespaces/default/tables"),
        ("POST", "/api/v1/transactions/catalog-ddl"),
        ("GET", "/iceberg/v1/config"),
        ("GET", "/api/2.1/unity-catalog/catalogs"),
        ("GET", "/internal/control-store/roots"),
    ] {
        let answer = send(&server, method, path, ADMIN, "k", json!({"name": "x"})).await;
        assert_eq!(
            answer.status,
            StatusCode::NOT_IMPLEMENTED,
            "{method} {path}"
        );
    }
    assert_eq!(metastore.data.take_counts(), Counts::default());
}

#[tokio::test]
async fn an_unauthorized_caller_gets_one_refusal_whatever_the_state() {
    let ready = Metastore::ready().await;
    let usable = ready.server().await;
    create(&usable, ADMIN, "k0", "sales").await;
    let forbidden = create(&usable, "stranger", "k1", "sales").await;
    let not_found = get(&usable, "stranger", "sales").await;
    assert_eq!(forbidden.status, StatusCode::FORBIDDEN);
    assert_eq!(not_found.status, StatusCode::NOT_FOUND);

    // Permissions were never bootstrapped.
    let metastore = Metastore::provisioned().await;
    mark(&metastore.indexed).await;
    let no_permissions = metastore.server().await;
    // The indexed root has no marker.
    let unmarked = Metastore::provisioned().await;
    unmarked.bootstrap().await;
    let no_marker = unmarked.server().await;
    // The indexed root has the marker of another metastore.
    let foreign = Metastore::provisioned().await;
    foreign.bootstrap().await;
    let other = ControlPlaneScope::new(TENANT, "other", "other").unwrap();
    let other = ScopedStorage::new_metastore_scoped(foreign.data.clone(), &other).unwrap();
    mark(&other).await;
    let bytes = other.get_raw(FORMAT_MARKER_PATH).await.unwrap();
    foreign
        .indexed
        .put_raw(FORMAT_MARKER_PATH, bytes, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
    let wrong_marker = foreign.server().await;

    for server in [&no_marker, &wrong_marker] {
        assert_eq!(create(server, "stranger", "k1", "sales").await, forbidden);
        assert_eq!(get(server, "stranger", "sales").await, not_found);
    }
    // Without permissions nobody is authorized, and nobody is denied either.
    // The answer is the same for everyone and has no reason.
    let unavailable = create(&no_permissions, "stranger", "k1", "sales").await;
    assert_unavailable(&unavailable);
    assert_eq!(
        create(&no_permissions, ADMIN, "k1", "sales").await,
        unavailable
    );
    assert_eq!(get(&no_permissions, "stranger", "sales").await, not_found);
    // The administrator learns that the metastore is unusable.
    for server in [&no_marker, &wrong_marker] {
        for answer in [
            create(server, ADMIN, "k1", "sales").await,
            get(server, ADMIN, "sales").await,
        ] {
            assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    // The same principal name in another tenant or another metastore.
    for (tenant, workspace) in [("globex", WORKSPACE), (TENANT, "finance")] {
        let who = (tenant, workspace, ADMIN);
        let path = "/api/v1/catalogs";
        let body = json!({"name": "sales"});
        assert_eq!(
            send_as(&usable, "POST", path, who, &key("k1"), body).await,
            forbidden
        );
        let path = "/api/v1/catalogs/sales";
        assert_eq!(
            send_as(&usable, "GET", path, who, "", Value::Null).await,
            not_found
        );
    }
    // The body cannot carry an identity.
    let body = json!({"name": "sales", "principal": ADMIN});
    let answer = send(
        &usable,
        "POST",
        "/api/v1/catalogs",
        "stranger",
        &key("k1"),
        body,
    )
    .await;
    assert!(answer.status.is_client_error(), "{}", answer.status);
}

type ConfigChange = fn(&mut Config);

#[tokio::test]
async fn an_unsafe_or_different_binding_does_not_start() {
    let metastore = Metastore::ready().await;
    let changes: [(&str, ConfigChange); 12] = [
        ("another allocation", |c| {
            c.indexed_catalog.as_mut().unwrap().operation_id = Uuid::new_v4();
        }),
        ("another metastore", |c| {
            c.indexed_catalog.as_mut().unwrap().metastore_id = "shared".into();
        }),
        ("one bucket", |c| {
            c.indexed_catalog.as_mut().unwrap().registry_bucket = "s3://catalog/".into();
        }),
        ("no audience", |c| c.jwt.audience = None),
        ("no issuer", |c| c.jwt.issuer = None),
        ("debug mode", |c| {
            c.debug = true;
            c.posture = Posture::Dev;
        }),
        ("no key", |c| c.jwt.hs256_secret = None),
        ("an empty key", |c| c.jwt.hs256_secret = Some(" ".into())),
        ("a malformed key", |c| {
            c.jwt.hs256_secret = None;
            c.jwt.rs256_public_key_pem = Some("not a key".into());
        }),
        ("two keys", |c| {
            c.jwt.rs256_public_key_pem = Some("k".into());
        }),
        ("iceberg", |c| c.iceberg.enabled = true),
        ("unity catalog", |c| c.unity_catalog.enabled = true),
    ];
    for (name, change) in changes {
        let mut config = metastore.config();
        change(&mut config);
        assert!(metastore.open(config).await.is_err(), "{name} started");
    }
}

#[tokio::test]
async fn a_create_needs_a_recent_canonical_uuidv7_key() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let head = metastore.head_version().await;
    let path = "/api/v1/catalogs";
    let body = || json!({"name": "sales"});
    let valid = key("k1");
    let v4 = Uuid::new_v4().to_string();
    for malformed in [
        "",
        "k1",
        v4.as_str(),
        &valid.to_uppercase(),
        &valid.replace('-', ""),
        &format!("{{{valid}}}"),
    ] {
        let answer = send(&server, "POST", path, ADMIN, malformed, body()).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{malformed}");
    }
    // A key that is too old, or too far ahead, may already have run.
    let hour = 60 * 60 * 1000;
    for other in [
        key_at("old", *START_MS - 24 * hour),
        key_at("new", *START_MS + hour),
    ] {
        let answer = send(&server, "POST", path, ADMIN, &other, body()).await;
        assert_eq!(answer.status, StatusCode::CONFLICT, "{}", answer.body);
        assert_eq!(answer.body["code"], "CATALOG_AUTHORITY_OUTCOME_UNAVAILABLE");
        assert!(!answer.retry_after);
        let refused = send(&server, "POST", path, "stranger", &other, body()).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
    }
    assert_eq!(metastore.head_version().await, head);
}

#[tokio::test]
async fn a_conflict_is_decided_again_on_the_new_state() {
    for (other, expected) in [
        ("unrelated", StatusCode::CREATED),
        ("sales", StatusCode::CONFLICT),
    ] {
        let metastore = Metastore::ready().await;
        let server = metastore.server().await;
        let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
        let task = tokio::spawn({
            let server = server.clone();
            async move { create(&server, ADMIN, "k1", "sales").await }
        });
        reached.await.unwrap();
        let winner = create(&server, ADMIN, "k2", other).await;
        assert_eq!(winner.status, StatusCode::CREATED);
        resume.send(()).unwrap();
        let late = task.await.unwrap();
        assert_eq!(late.status, expected, "{other}: {}", late.body);
        assert_eq!(get(&server, ADMIN, other).await.body, winner.body);
        assert_eq!(
            get(&server, ADMIN, "sales").await.status,
            StatusCode::OK,
            "{other}"
        );
        let published = if expected == StatusCode::CREATED {
            2
        } else {
            1
        };
        assert_eq!(metastore.selected().await.0.len(), published);
    }
}

/// A new position is a new HEAD. A pending write that is still allowed is
/// authorized again and names the position that allowed it.
#[tokio::test]
async fn a_pending_write_is_authorized_again_at_a_new_position() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let server = metastore.server().await;
    let first = metastore.position().await.unwrap();
    let (reached, resume) = metastore.data.arm_paused(Fault::Delay);
    let task = tokio::spawn(async move { create(&server, "bob", "k1", "sales").await });
    reached.await.unwrap();
    metastore
        .create_catalog_grant("carol", LifecycleState::Active)
        .await;
    resume.send(()).unwrap();
    assert_eq!(task.await.unwrap().status, StatusCode::CREATED);
    let second = metastore.position().await.unwrap();
    assert_ne!(first, second);
    let (audit, _) = metastore.selected().await;
    assert_eq!(audit.len(), 1);
    assert_eq!(
        audit[0]["permissions"],
        json!({"sequence": second.0, "event_id": second.1})
    );
}

/// A prefix that cannot be loaded admits nobody. An earlier one is never used.
#[tokio::test]
async fn a_missing_or_damaged_prefix_refuses_everyone() {
    let metastore = Metastore::ready().await;
    metastore.creator("bob").await;
    let created = create(&metastore.server().await, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let events = format!("tenant={TENANT}/workspace={WORKSPACE}/ledger/metastore/");
    let last = format!("{events}{}.json", metastore.latest().await.1);
    let earlier = metastore
        .data
        .objects(&events)
        .await
        .into_keys()
        .find(|path| *path != last)
        .unwrap();
    for path in [&last, &earlier] {
        let bytes = metastore.data.inner.get(path).await.unwrap();
        for damaged in [None, Some(Bytes::from_static(b"{}"))] {
            metastore.data.inner.delete(path).await.unwrap();
            if let Some(bytes) = damaged {
                let put = metastore
                    .data
                    .inner
                    .put(path, bytes, WritePrecondition::None);
                put.await.unwrap();
            }
            assert_refused(&metastore.server().await).await;
        }
        let put = metastore
            .data
            .inner
            .put(path, bytes, WritePrecondition::None);
        put.await.unwrap();
    }

    // A running server that had the prefix before the damaged entry.
    let warm = metastore.server().await;
    assert_eq!(get(&warm, ADMIN, "sales").await.status, StatusCode::OK);
    metastore
        .create_catalog_grant("bob", LifecycleState::Deleted)
        .await;
    let last = format!("{events}{}.json", metastore.latest().await.1);
    let bytes = metastore.data.inner.get(&last).await.unwrap();
    metastore.data.inner.delete(&last).await.unwrap();
    let head = metastore.head_version().await;
    assert_refused(&warm).await;
    assert_eq!(metastore.head_version().await, head);
    let put = metastore
        .data
        .inner
        .put(&last, bytes, WritePrecondition::None);
    put.await.unwrap();
    assert_eq!(get(&warm, ADMIN, "sales").await.raw, created.raw);
}

/// A request needs the entries up to its position and not the live watermark.
#[tokio::test]
async fn a_damaged_live_watermark_does_not_stop_requests() {
    let metastore = Metastore::ready().await;
    let warm = metastore.server().await;
    let created = create(&warm, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);

    let (reached, resume) = metastore.data.pause_after_pin();
    let older_pin = tokio::spawn({
        let warm = warm.clone();
        async move { get(&warm, ADMIN, "sales").await }
    });
    reached.await.unwrap();
    metastore.creator("bob").await;
    let answer = create(&warm, "bob", "k1", "new").await;
    assert_eq!(answer.status, StatusCode::CREATED, "{}", answer.body);

    let marker = format!("tenant={TENANT}/workspace={WORKSPACE}{LATEST_WATERMARK}");
    metastore.data.inner.head(&marker).await.unwrap().unwrap();
    let put = metastore.data.inner.put(
        &marker,
        Bytes::from_static(b"damaged"),
        WritePrecondition::None,
    );
    put.await.unwrap();
    resume.send(()).unwrap();
    assert_eq!(older_pin.await.unwrap().raw, created.raw);
    let cold = metastore.server().await;
    assert_eq!(get(&cold, ADMIN, "sales").await.raw, created.raw);
    // Publication still needs the watermark, to settle the ledger.
    assert!(metastore.publish().await.is_err());
}

/// The permissions could not be loaded. That is no denial, and it has no reason.
fn assert_unavailable(answer: &Answer) {
    assert_eq!(
        answer.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        answer.body
    );
    assert_eq!(
        answer.body.get("code").unwrap(),
        "CATALOG_AUTHORITY_UNAVAILABLE"
    );
    assert!(answer.retry_after);
}

/// The administrator gets nothing, for a stored result and for a new request.
async fn assert_refused(server: &Router) {
    for (label, name) in [("k0", "sales"), ("k1", "new")] {
        assert_unavailable(&create(server, ADMIN, label, name).await);
    }
    assert_eq!(
        get(server, ADMIN, "sales").await.status,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn a_warm_permission_view_cannot_carry_a_marker_across_requests() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let workspace = ScopedStorage::new(metastore.data.clone(), TENANT, WORKSPACE).unwrap();
    let marker = workspace.get_raw(FORMAT_MARKER_PATH).await.unwrap();
    let version = metastore.head_version().await;
    workspace.delete(FORMAT_MARKER_PATH).await.unwrap();
    assert_refused(&server).await;
    for invalid in [
        Bytes::new(),
        Bytes::from(vec![b'x'; 16 * 1024 + 1]),
        metastore.indexed.get_raw(FORMAT_MARKER_PATH).await.unwrap(),
    ] {
        workspace
            .put_raw(FORMAT_MARKER_PATH, invalid, WritePrecondition::None)
            .await
            .unwrap();
        assert_refused(&server).await;
    }
    assert_eq!(metastore.head_version().await, version);
    workspace
        .put_raw(FORMAT_MARKER_PATH, marker, WritePrecondition::None)
        .await
        .unwrap();
    assert_eq!(create(&server, ADMIN, "k0", "sales").await, created);
}

#[tokio::test]
async fn a_mixed_layout_blocks_inline_reads_replays_and_writes() {
    let metastore = Metastore::ready().await;
    let server = metastore.server().await;
    let created = create(&server, ADMIN, "k0", "sales").await;
    assert_eq!(created.status, StatusCode::CREATED);
    let version = metastore.head_version().await;
    let legacy = arco_core::CatalogPaths::BOOTSTRAP;
    metastore
        .indexed
        .put_raw(
            legacy,
            Bytes::from_static(b"unexpected"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    for answer in [
        get(&server, ADMIN, "sales").await,
        create(&server, ADMIN, "k0", "sales").await,
        create(&server, ADMIN, "k1", "new").await,
    ] {
        assert!(answer.status.is_server_error(), "{}", answer.body);
    }
    assert_eq!(metastore.head_version().await, version);
    metastore.indexed.delete(legacy).await.unwrap();
    assert_eq!(create(&server, ADMIN, "k0", "sales").await, created);
}

#[tokio::test]
async fn requests_use_a_fixed_number_of_storage_calls() {
    let metastore = Metastore::ready().await;
    let warm = metastore.server().await;
    create(&warm, ADMIN, "k1", "first").await;
    get(&warm, ADMIN, "first").await;
    let steps = std::cell::Cell::new(0);
    let calls = || {
        steps.set(metastore.data.steps.take());
        (
            metastore.data.take_counts(),
            metastore.registry.take_counts(),
        )
    };
    for case in ["warm", "cold", "packed"] {
        if case == "packed" {
            metastore.engine().pack().await.unwrap();
        }
        // Opening a server is not part of its first request.
        let (for_create, for_get) = if case == "warm" {
            (warm.clone(), warm.clone())
        } else {
            (metastore.server().await, metastore.server().await)
        };
        calls();
        let created = create(&for_create, ADMIN, case, case).await;
        let create_calls = calls();
        let create_steps = steps.get();
        assert_eq!(created.status, StatusCode::CREATED);
        if case == "packed" {
            metastore.engine().pack().await.unwrap();
            calls();
        }
        assert_eq!(get(&for_get, ADMIN, case).await.status, StatusCode::OK);
        let get_calls = calls();
        let get_steps = steps.get();
        let for_replay = if case == "warm" {
            warm.clone()
        } else {
            metastore.server().await
        };
        calls();
        let replayed = create(&for_replay, ADMIN, case, case).await;
        assert_eq!(replayed, created);
        let replay_calls = calls();
        let replay_steps = steps.get();
        println!("{case} create (data, registry): {create_calls:?} in {create_steps} steps");
        println!("{case} get (data, registry): {get_calls:?} in {get_steps} steps");
        println!("{case} replay (data, registry): {replay_calls:?} in {replay_steps} steps");
        // Upper bounds include both backends. Never trade a physical GET
        // for a hidden probe, or hide serial work by counting only requests.
        let budgets = match case {
            "warm" => [(11, 5), (8, 3), (8, 4)],
            "cold" => [(48, 31), (45, 28), (45, 29)],
            "packed" => [(53, 36), (53, 32), (57, 35)],
            _ => unreachable!(),
        };
        for (index, (((data, registry), depth), (requests, serial))) in
            [create_calls, get_calls, replay_calls]
                .into_iter()
                .zip([create_steps, get_steps, replay_steps])
                .zip(budgets)
                .enumerate()
        {
            let count = data.total() + registry.total();
            assert!(
                count <= requests && depth <= serial,
                "{case} operation {index}: {count}/{depth} exceeds {requests}/{serial}"
            );
            assert_eq!(data.put, u32::from(index == 0));
            assert_eq!(data.list + registry.list + registry.put, 0);
            assert!(
                registry.get_with_meta >= 1,
                "every request checks the external allocation"
            );
            assert!(data.head >= 3, "missing layout probes");
            if case == "warm" {
                assert_eq!(
                    data,
                    Counts {
                        get_with_meta: if index == 0 { 5 } else { 4 },
                        head: 3,
                        put: u32::from(index == 0),
                        ..Counts::default()
                    }
                );
                assert_eq!(
                    registry,
                    Counts {
                        get_with_meta: if index == 0 { 2 } else { 1 },
                        ..Counts::default()
                    }
                );
            }
        }
    }
}
