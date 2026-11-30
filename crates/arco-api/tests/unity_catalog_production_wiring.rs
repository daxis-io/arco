//! Production wiring of the Unity Catalog facade's authorization view.
//!
//! The UC facade's authorized routes evaluate a compiled permission view. The
//! deployed server used to construct `UnityCatalogState::new`, whose
//! `compiled_permissions` is `None`, so `require_authz` short-circuited to
//! `permissions_unavailable` and every authorized UC route — including the
//! storage-governance projection republish recovery route — was permanently
//! deny-closed in production, even for a METASTORE `Manage` administrator.
//! The recovery handler existed but could not be reached.
//!
//! These tests drive the real `ServerBuilder` router (the same
//! `create_router` path the deployed server uses, including the UC auth
//! middleware and the mounted UC service) rather than injecting a permission
//! view into a hand-built `UnityCatalogState`.
//!
//! The metastore ledger head tests run the same router over storage that
//! fails one event write, or reports the head's reservations and pending
//! watermark as long idle, and check that a failed or abandoned append no
//! longer wedges authorization or governance writes.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arco_api::config::Config;
use arco_api::server::ServerBuilder;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::publish::load_published_storage_governance;
use arco_core::error::Result as CoreResult;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, ScopedStorage};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use tower::ServiceExt;

const TENANT: &str = "tenant1";
const WORKSPACE: &str = "workspace1";
const ADMIN: &str = "user_admin";
const NON_ADMIN: &str = "user_intruder";

/// End-to-end #362 recovery through the production wiring: a durable
/// governance commit whose synchronous publication fails leaves the projection
/// stale, and a METASTORE `Manage` administrator heals it by calling the
/// mounted republish route — 200, exact-watermark recovery, no new ledger
/// events.
#[tokio::test]
async fn metastore_admin_can_republish_through_the_production_router() {
    let flaky = Arc::new(PublicationFaultBackend::new(Arc::new(MemoryBackend::new())));
    let backend: Arc<dyn StorageBackend> = flaky.clone();
    seed_metastore_admin(&backend).await;
    let router = production_router(Arc::clone(&backend));

    // A durable governance commit whose publication fails leaves the
    // projection behind the ledger.
    flaky.fail_publication_writes(true);
    let (status, _) = uc_request(
        &router,
        ADMIN,
        "POST",
        "/api/2.1/unity-catalog/storage-credentials",
        serde_json::json!({
            "credential_id": "cred_01",
            "name": "lakehouse-prod",
            "cloud": "gcs",
            "owner": "owner"
        }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a failed publication must fail loud"
    );

    let scoped = scoped(&backend);
    let events = MetastoreLedger::new(scoped.clone())
        .expect("metastore ledger")
        .load_events()
        .await
        .expect("ledger events");
    assert_eq!(
        events.len(),
        3,
        "the seeded grant/principal events plus the durable credential commit"
    );
    assert!(
        load_published_storage_governance(&scoped).await.is_err(),
        "the projection must be stale after the failed publication"
    );

    // Recovery through the production route, as the administrator.
    flaky.fail_publication_writes(false);
    let (status, payload) = uc_request(
        &router,
        ADMIN,
        "POST",
        "/api/2.1/unity-catalog/storage-governance/projection/republish",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a METASTORE Manage administrator must be able to invoke republish through the \
         production wiring: {payload}"
    );
    assert_eq!(payload["status"], "published");
    let latest = events
        .iter()
        .max_by_key(|event| event.sequence)
        .expect("latest event");
    assert_eq!(payload["ledger_watermark"], latest.event_id.as_str());

    let published = load_published_storage_governance(&scoped)
        .await
        .expect("healed projection");
    assert_eq!(published.ledger_watermark, latest.event_id);
    let events_after = MetastoreLedger::new(scoped)
        .expect("metastore ledger")
        .load_events()
        .await
        .expect("ledger events after republish");
    assert_eq!(
        events_after.len(),
        events.len(),
        "republish must append no ledger events"
    );
}

/// The same production route denies a principal without METASTORE `Manage`.
#[tokio::test]
async fn non_manage_principal_is_denied_republish_through_the_production_router() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_metastore_admin(&backend).await;
    let router = production_router(Arc::clone(&backend));

    let (status, payload) = uc_request(
        &router,
        NON_ADMIN,
        "POST",
        "/api/2.1/unity-catalog/storage-governance/projection/republish",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "a principal without METASTORE Manage must be denied: {payload}"
    );
}

/// Fail-closed baseline: with no grant in the scope's ledger, the compiled
/// view authorizes nobody, so the recovery route stays denied rather than
/// falling open.
#[tokio::test]
async fn empty_metastore_scope_authorizes_nobody_for_republish() {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let router = production_router(Arc::clone(&backend));

    let (status, _) = uc_request(
        &router,
        ADMIN,
        "POST",
        "/api/2.1/unity-catalog/storage-governance/projection/republish",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

/// One failed governance event write no longer wedges the workspace. The
/// failed append consumes its sequence with a no-op instead of leaving the
/// pending watermark ahead, so authorization keeps working and the retried
/// request commits at the next sequence. Before the fix every authorized
/// request returned 403 `permissions_unavailable` from then on.
#[tokio::test]
async fn failed_governance_event_write_does_not_wedge_workspace_authorization() {
    let faulty = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let backend: Arc<dyn StorageBackend> = faulty.clone();
    seed_metastore_admin(&backend).await;
    let router = production_router(Arc::clone(&backend));

    faulty.fail_next_event_put();
    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the failed write fails the request: {payload}"
    );

    let (status, payload) = list_storage_credentials(&router).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "authorization must survive the failed append: {payload}"
    );
    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "the retried request commits: {payload}"
    );

    let scoped = scoped(&backend);
    let watermark = MetastoreLedger::new(scoped.clone())
        .expect("metastore ledger")
        .latest_watermark()
        .await
        .expect("the ledger head settles")
        .expect("a non-empty ledger");
    assert_eq!(watermark.sequence, 4);
    let aborted = slot_object(&scoped, 3).await;
    assert_eq!(aborted["mutation"]["kind"], "append_aborted", "{aborted}");
}

/// A governance write whose own event key stays unreadable through the
/// append's reread fails without wedging the workspace: the writer fences its
/// own slot, so authorization keeps working and the retried request commits
/// at the next sequence.
#[tokio::test]
async fn unreadable_governance_event_key_does_not_wedge_workspace_authorization() {
    let faulty = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let backend: Arc<dyn StorageBackend> = faulty.clone();
    seed_metastore_admin(&backend).await;
    let router = production_router(Arc::clone(&backend));

    faulty.fail_absent_event_heads(2);
    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the unreadable event key fails the request: {payload}"
    );

    let (status, payload) = list_storage_credentials(&router).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "authorization must survive the failed append: {payload}"
    );
    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "the retried request commits: {payload}"
    );

    let scoped = scoped(&backend);
    let watermark = MetastoreLedger::new(scoped.clone())
        .expect("metastore ledger")
        .latest_watermark()
        .await
        .expect("the ledger head settles")
        .expect("a non-empty ledger");
    assert_eq!(watermark.sequence, 4);
    let aborted = slot_object(&scoped, 3).await;
    assert_eq!(aborted["mutation"]["kind"], "append_aborted", "{aborted}");
}

/// An append that crashed after its pending marker landed heals through
/// ordinary authorized requests once the pending bound has passed. Before the
/// fix every authorized request returned 403 forever.
#[tokio::test]
async fn crashed_append_heals_through_authorized_requests_after_the_bound() {
    let faulty = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let backend: Arc<dyn StorageBackend> = faulty.clone();
    seed_metastore_admin(&backend).await;
    let scoped = scoped(&backend);
    reserve_sequence(&scoped, 3, "event_crashed").await;
    scoped
        .put_raw(
            "ledger/metastore-latest/pending.json",
            Bytes::from_static(br#"{"event_id":"event_crashed","sequence":3}"#),
            WritePrecondition::None,
        )
        .await
        .expect("pending marker");
    faulty.age_ledger_heads();
    let router = production_router(Arc::clone(&backend));

    let (status, payload) = list_storage_credentials(&router).await;
    assert_eq!(status, StatusCode::OK, "{payload}");
    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(status, StatusCode::CREATED, "{payload}");
    let aborted = slot_object(&scoped, 3).await;
    assert_eq!(aborted["mutation"]["kind"], "append_aborted", "{aborted}");
}

/// A reservation abandoned before its pending marker blocks the next
/// governance write once, then is settled. Before the fix every governance
/// write at that sequence returned 409 forever.
#[tokio::test]
async fn orphan_reservation_stops_blocking_governance_writes_after_the_bound() {
    let faulty = Arc::new(LedgerFaultBackend::new(Arc::new(MemoryBackend::new())));
    let backend: Arc<dyn StorageBackend> = faulty.clone();
    seed_metastore_admin(&backend).await;
    let scoped = scoped(&backend);
    reserve_sequence(&scoped, 3, "event_orphan").await;
    faulty.age_ledger_heads();
    let router = production_router(Arc::clone(&backend));

    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "the colliding write loses its sequence: {payload}"
    );
    let (status, payload) = create_storage_credential(&router).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "the retried write commits after the orphan is settled: {payload}"
    );
    let aborted = slot_object(&scoped, 3).await;
    assert_eq!(aborted["mutation"]["kind"], "append_aborted", "{aborted}");
}

async fn create_storage_credential(router: &Router) -> (StatusCode, serde_json::Value) {
    uc_request(
        router,
        ADMIN,
        "POST",
        "/api/2.1/unity-catalog/storage-credentials",
        serde_json::json!({
            "credential_id": "cred_01",
            "name": "lakehouse-prod",
            "cloud": "gcs",
            "owner": "owner"
        }),
    )
    .await
}

async fn list_storage_credentials(router: &Router) -> (StatusCode, serde_json::Value) {
    uc_request(
        router,
        ADMIN,
        "GET",
        "/api/2.1/unity-catalog/storage-credentials",
        serde_json::Value::Null,
    )
    .await
}

async fn reserve_sequence(scoped: &ScopedStorage, sequence: u64, event_id: &str) {
    scoped
        .put_raw(
            &format!("ledger/metastore-sequences/{sequence:020}.event_id"),
            Bytes::copy_from_slice(event_id.as_bytes()),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("sequence reservation");
}

/// Reads the ledger object that occupies one sequence slot.
async fn slot_object(scoped: &ScopedStorage, sequence: u64) -> serde_json::Value {
    let owner = scoped
        .get_raw(&format!(
            "ledger/metastore-sequences/{sequence:020}.event_id"
        ))
        .await
        .expect("slot reservation");
    let owner = String::from_utf8(owner.to_vec()).expect("event ID");
    let bytes = scoped
        .get_raw(&format!("ledger/metastore/{owner}.json"))
        .await
        .expect("slot object");
    serde_json::from_slice(&bytes).expect("slot object JSON")
}

fn production_router(backend: Arc<dyn StorageBackend>) -> Router {
    let mut config = Config {
        debug: true,
        ..Config::default()
    };
    config.unity_catalog.enabled = true;
    ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router()
}

fn scoped(backend: &Arc<dyn StorageBackend>) -> ScopedStorage {
    ScopedStorage::new(Arc::clone(backend), TENANT, WORKSPACE).expect("scoped storage")
}

/// Seeds the scope's metastore ledger with an active principal and a MANAGE
/// grant on the scope's METASTORE securable — the authoritative state the
/// production permission source compiles into an administrator.
async fn seed_metastore_admin(backend: &Arc<dyn StorageBackend>) {
    let scope = ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).expect("scope");
    let ledger = MetastoreLedger::new(scoped(backend)).expect("metastore ledger");
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "event_principal_001",
            1,
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: ADMIN.to_string(),
                name: ADMIN.to_string(),
                principal_kind: PrincipalKind::User,
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_000,
                properties: BTreeMap::new(),
            }),
        ))
        .await
        .expect("append principal event");
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "event_grant_002",
            2,
            MetastoreMutation::GrantUpserted(GrantRecord {
                grant_id: "grant_metastore_admin".to_string(),
                object_id: scope.metastore_id().to_string(),
                object_type: "METASTORE".to_string(),
                principal_id: ADMIN.to_string(),
                privilege: "MANAGE".to_string(),
                owner: "owner".to_string(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1_800_000_000_001,
                properties: BTreeMap::new(),
                identity_cut: None,
            }),
        ))
        .await
        .expect("append grant event");
    // Publish at the seeded watermark so the governance route's pre-commit
    // self-heal is a no-op and the injected fault lands on the *post-commit*
    // publication, reproducing "durable commit, failed publication".
    arco_catalog::metastore::publish::publish_current_metastore_projection(
        &scoped(backend),
        &arco_catalog::metastore::projections::ProjectionRegistry::default(),
    )
    .await
    .expect("publish seeded projection");
}

async fn uc_request(
    router: &Router,
    principal: &str,
    method: &str,
    uri: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Tenant-Id", TENANT)
        .header("X-Workspace-Id", WORKSPACE)
        .header("X-User-Id", principal)
        .body(Body::from(body.to_string()))
        .expect("request");
    let response = router
        .clone()
        .oneshot(request)
        .await
        .expect("route production request");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let payload = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null)
    };
    (status, payload)
}

/// Backend that fails the next metastore event write once, fails a number of
/// reads of metastore event keys that hold no object, and can report the
/// ledger head's reservations and pending marker as idle for an hour.
struct LedgerFaultBackend {
    inner: Arc<dyn StorageBackend>,
    fail_next_event_put: AtomicBool,
    failing_absent_event_heads: AtomicUsize,
    age_ledger_heads: AtomicBool,
}

impl std::fmt::Debug for LedgerFaultBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LedgerFaultBackend").finish()
    }
}

impl LedgerFaultBackend {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            fail_next_event_put: AtomicBool::new(false),
            failing_absent_event_heads: AtomicUsize::new(0),
            age_ledger_heads: AtomicBool::new(false),
        }
    }

    fn fail_next_event_put(&self) {
        self.fail_next_event_put.store(true, Ordering::SeqCst);
    }

    /// Fails the next `count` HEADs of metastore event keys that hold no
    /// object. An append reads its own event key before it writes it, while
    /// the hot latest-watermark path reads only an event key that exists.
    fn fail_absent_event_heads(&self, count: usize) {
        self.failing_absent_event_heads
            .store(count, Ordering::SeqCst);
    }

    fn age_ledger_heads(&self) {
        self.age_ledger_heads.store(true, Ordering::SeqCst);
    }

    fn is_ledger_head(path: &str) -> bool {
        path.contains("/ledger/metastore-sequences/")
            || path.ends_with("/ledger/metastore-latest/pending.json")
    }
}

#[async_trait::async_trait]
impl StorageBackend for LedgerFaultBackend {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        // Only event objects live under `ledger/metastore/`.
        if path.contains("/ledger/metastore/")
            && self.fail_next_event_put.swap(false, Ordering::SeqCst)
        {
            return Err(arco_core::Error::Storage {
                message: format!("injected metastore event write failure: {path}"),
                source: None,
            });
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> CoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        let mut meta = self.inner.head(path).await?;
        if meta.is_none()
            && path.contains("/ledger/metastore/")
            && self
                .failing_absent_event_heads
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            return Err(arco_core::Error::Storage {
                message: format!("injected metastore event read failure: {path}"),
                source: None,
            });
        }
        if self.age_ledger_heads.load(Ordering::SeqCst) && Self::is_ledger_head(path) {
            if let Some(meta) = meta.as_mut() {
                meta.last_modified = Some(chrono::Utc::now() - chrono::Duration::hours(1));
            }
        }
        Ok(meta)
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.inner.signed_url(path, expiry).await
    }
}

/// Backend that fails writes to projection publication paths on demand.
struct PublicationFaultBackend {
    inner: Arc<dyn StorageBackend>,
    fail_publication_writes: AtomicBool,
}

impl std::fmt::Debug for PublicationFaultBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublicationFaultBackend").finish()
    }
}

impl PublicationFaultBackend {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            fail_publication_writes: AtomicBool::new(false),
        }
    }

    fn fail_publication_writes(&self, fail: bool) {
        self.fail_publication_writes.store(fail, Ordering::SeqCst);
    }

    fn is_publication_path(path: &str) -> bool {
        path.contains("manifests/metastore_projection") || path.contains("snapshots/metastore/")
    }
}

impl StorageBackend for PublicationFaultBackend {
    fn get<'life0, 'life1, 'async_trait>(
        &'life0 self,
        path: &'life1 str,
    ) -> Pin<Box<dyn Future<Output = CoreResult<Bytes>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move { self.inner.get(path).await })
    }

    fn get_range<'life0, 'life1, 'async_trait>(
        &'life0 self,
        path: &'life1 str,
        range: Range<u64>,
    ) -> Pin<Box<dyn Future<Output = CoreResult<Bytes>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move { self.inner.get_range(path, range).await })
    }

    fn put<'life0, 'life1, 'async_trait>(
        &'life0 self,
        path: &'life1 str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Pin<Box<dyn Future<Output = CoreResult<WriteResult>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move {
            if self.fail_publication_writes.load(Ordering::SeqCst)
                && Self::is_publication_path(path)
            {
                return Err(arco_core::Error::Storage {
                    message: format!("injected publication write failure: {path}"),
                    source: None,
                });
            }
            self.inner.put(path, data, precondition).await
        })
    }

    fn delete<'life0, 'life1, 'async_trait>(
        &'life0 self,
        path: &'life1 str,
    ) -> Pin<Box<dyn Future<Output = CoreResult<()>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move { self.inner.delete(path).await })
    }

    fn list<'life0, 'life1, 'async_trait>(
        &'life0 self,
        prefix: &'life1 str,
    ) -> Pin<Box<dyn Future<Output = CoreResult<Vec<ObjectMeta>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move { self.inner.list(prefix).await })
    }

    fn head<'life0, 'life1, 'async_trait>(
        &'life0 self,
        path: &'life1 str,
    ) -> Pin<Box<dyn Future<Output = CoreResult<Option<ObjectMeta>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move { self.inner.head(path).await })
    }

    fn signed_url<'life0, 'life1, 'async_trait>(
        &'life0 self,
        path: &'life1 str,
        expiry: Duration,
    ) -> Pin<Box<dyn Future<Output = CoreResult<String>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: Sync + 'async_trait,
    {
        Box::pin(async move { self.inner.signed_url(path, expiry).await })
    }
}
