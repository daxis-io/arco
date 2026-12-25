//! Enforcing authorization from a signed token to a decision.
//!
//! Each case uses the real authentication middleware, the server's own
//! permission source, and a ledger that `bootstrap_metastore` wrote. No route
//! enforces yet, so a probe handler stands in for one.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::authz::access::CatalogOperation;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::enforce::{AccessRequest, CatalogAuthorizer, CatalogCaller};
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::authz::securable::SecurableChain;
use arco_catalog::authz::visibility::ResolvedPath;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::bootstrap::{BOOTSTRAP_RECEIPT_PATH, BootstrapSpec};
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_catalog::metastore::ledger::{MetastoreLedger, MetastoreLedgerWatermark};
use arco_catalog::metastore::slot_intent::metastore_slot_intent_path;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::{CompiledPermissionSource, UnityCatalogState, unity_catalog_router};
use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::routing::post;
use bytes::Bytes;
use chrono::Utc;
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tower::ServiceExt;

use crate::config::{Config, Posture};
use crate::context::{VerifiedCaller, auth_middleware};
use crate::error::ApiError;
use crate::server::AppState;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const ISSUER: &str = "https://issuer.example";
const OTHER_ISSUER: &str = "https://other.example";
const AUDIENCE: &str = "arco";
const KEY: &str = "enforcing-authorization-test-signing-key";
const ADMIN: &str = "admin";

fn scope() -> ControlPlaneScope {
    scope_of(TENANT)
}

/// Every tenant here uses the same workspace name.
fn scope_of(tenant: &str) -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias(tenant, WORKSPACE).unwrap()
}

fn token_binding() -> IdentityBinding {
    IdentityBinding::new(ISSUER, "sub")
}

/// Loads what a HEAD that covers every ledger entry would name.
async fn enforcing(
    source: &dyn CompiledPermissionSource,
    backend: Arc<dyn StorageBackend>,
    scope: &ControlPlaneScope,
) -> arco_catalog::Result<CatalogAuthorizer> {
    let storage = ScopedStorage::new(backend, scope.tenant_id(), scope.workspace_id())?;
    let latest = MetastoreLedger::new(storage)?.latest_watermark().await?;
    let latest = latest.unwrap_or_else(|| MetastoreLedgerWatermark {
        event_id: "none".into(),
        sequence: 1,
    });
    source.enforcing_authorizer(scope, &latest).await
}

struct Root {
    tenant: &'static str,
    backend: Arc<MemoryBackend>,
    storage: ScopedStorage,
    ledger: MetastoreLedger,
}

async fn bootstrap(ledger: &MetastoreLedger) {
    let spec = BootstrapSpec {
        principal: ADMIN.into(),
        break_glass: Vec::new(),
        probe_principals: Vec::new(),
        starter_grants: Vec::new(),
        identity_cut: None,
        binding: Some(token_binding()),
    };
    ledger
        .bootstrap_metastore(&spec, "operator", false)
        .await
        .unwrap();
}

impl Root {
    /// A root with an active ledger protocol, and a marker when `with_marker`.
    async fn new(with_marker: bool) -> Self {
        Self::on(Arc::new(MemoryBackend::new()), TENANT, with_marker).await
    }

    async fn on(backend: Arc<MemoryBackend>, tenant: &'static str, with_marker: bool) -> Self {
        let storage = ScopedStorage::new(backend.clone(), tenant, WORKSPACE).unwrap();
        activate_ledger_protocol(
            &storage,
            LedgerDrainAttestation {
                attested_by: "operator".into(),
                deployment_id: "deployment-1".into(),
                statement: "new root without writers".into(),
                attested_at_ms: 1,
            },
        )
        .await
        .unwrap();
        let ledger = MetastoreLedger::new(storage.clone()).unwrap();
        let root = Self {
            tenant,
            backend,
            storage,
            ledger,
        };
        if with_marker {
            root.publish_marker().await;
        }
        root
    }

    async fn bootstrap(&self) {
        bootstrap(&self.ledger).await;
    }

    async fn publish_marker(&self) {
        let marker = FormatCapabilityMarkerV1::new(
            self.storage.scope(),
            MarkerAttestation {
                attested_by: "operator".into(),
                drain_attestation: "new root without writers".into(),
                attested_at_ms: 1,
            },
        )
        .unwrap();
        publish_format_marker(&self.storage, &marker).await.unwrap();
    }

    /// Puts the receipt back to the state a crash leaves before its commit.
    async fn uncommit_receipt(&self) {
        let receipt = self.storage.get_raw(BOOTSTRAP_RECEIPT_PATH).await.unwrap();
        let mut receipt: Value = serde_json::from_slice(&receipt).unwrap();
        let phase = receipt.get_mut("phase").unwrap();
        assert_eq!(*phase, "committed");
        *phase = json!("events_committed");
        self.overwrite(BOOTSTRAP_RECEIPT_PATH, receipt.to_string().into_bytes())
            .await;
    }

    async fn bootstrapped() -> Self {
        let root = Self::new(true).await;
        root.bootstrap().await;
        root
    }

    /// Appends one event and returns its ID.
    async fn append(&self, mutation: MetastoreMutation) -> String {
        let sequence = self
            .ledger
            .latest_watermark()
            .await
            .unwrap()
            .map_or(1, |head| head.sequence + 1);
        let id = ulid::Ulid::new().to_string();
        let event = MetastoreEvent::new_scoped(&scope_of(self.tenant), &id, sequence, mutation);
        self.ledger.append_owned(&event).await.unwrap();
        id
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

    async fn bind(&self, id: &str) {
        self.append(MetastoreMutation::PrincipalIdentityBound {
            principal_id: id.into(),
            binding: token_binding(),
        })
        .await;
    }

    async fn grant_create_catalog(&self, id: &str, lifecycle_state: LifecycleState) -> String {
        self.append(MetastoreMutation::GrantUpserted(GrantRecord {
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
        }))
        .await
    }

    /// Loads the evidence in a new server process, whose cache is empty.
    async fn cold_load(&self) -> arco_catalog::Result<CatalogAuthorizer> {
        let state = AppState::new(production(ISSUER), self.backend.clone());
        let source = state.catalog_permissions.as_ref();
        enforcing(source, self.backend.clone(), &scope_of(self.tenant)).await
    }

    async fn assert_cold_load_refused(&self, reason: &str) {
        let error = self.cold_load().await.expect_err(reason).to_string();
        assert!(error.contains(reason), "{reason}: {error}");
    }

    async fn overwrite(&self, path: &str, bytes: Vec<u8>) {
        self.storage
            .put_raw(path, bytes.into(), WritePrecondition::None)
            .await
            .unwrap();
    }

    fn server(&self, config: Config) -> Router {
        let state = Arc::new(AppState::new(config, self.backend.clone()));
        Router::new()
            .route("/probe", post(create_catalog_probe))
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                auth_middleware,
            ))
            .with_state(state)
    }
}

/// What an enforcing create route does before it touches catalog state. Every
/// refusal has one answer, so it does not tell an unusable root from a usable
/// one. The operator gets the reason from the log.
async fn create_catalog_probe(
    State(state): State<Arc<AppState>>,
    caller: VerifiedCaller,
) -> Result<StatusCode, ApiError> {
    let refused = || ApiError::forbidden("catalog creation is forbidden");
    let scope = scope();
    let caller = caller.for_scope(&scope).map_err(|_| refused())?;
    let source = state.catalog_permissions.as_ref();
    let authorizer = enforcing(source, state.storage_backend()?, &scope)
        .await
        .map_err(|error| {
            tracing::warn!(%error, "enforcing authorization is unavailable");
            refused()
        })?;
    if allows_create(&authorizer, &caller, scope.metastore_id()) {
        Ok(StatusCode::OK)
    } else {
        Err(refused())
    }
}

fn allows_create(authorizer: &CatalogAuthorizer, caller: &CatalogCaller, metastore: &str) -> bool {
    let request = AccessRequest::new(
        CatalogOperation::CreateCatalog {
            custom_storage_root: false,
        },
        ResolvedPath::found(SecurableChain::metastore(metastore, None)),
        "probe",
    );
    authorizer.authorize(caller, &request).is_allowed()
}

fn production(issuer: &str) -> Config {
    let mut config = Config {
        debug: false,
        posture: Posture::Private,
        ..Config::default()
    };
    config.jwt.hs256_secret = Some(KEY.into());
    config.jwt.issuer = Some(issuer.into());
    config.jwt.audience = Some(AUDIENCE.into());
    config
}

/// Debug mode with the same token settings as production.
fn debug_server() -> Config {
    Config {
        debug: true,
        posture: Posture::Dev,
        ..production(ISSUER)
    }
}

fn claims(issuer: &str, subject: &str) -> Value {
    json!({
        "iss": issuer, "aud": AUDIENCE, "sub": subject,
        "tenant": TENANT, "workspace": WORKSPACE,
        "exp": Utc::now().timestamp() + 600,
    })
}

fn sign(claims: &Value, key: &str) -> (&'static str, String) {
    let token = encode(
        &Header::default(),
        claims,
        &EncodingKey::from_secret(key.as_bytes()),
    )
    .unwrap();
    ("authorization", format!("Bearer {token}"))
}

fn token(issuer: &str, subject: &str) -> (&'static str, String) {
    sign(&claims(issuer, subject), KEY)
}

fn identity_headers(subject: &str) -> Vec<(&'static str, String)> {
    vec![
        ("x-tenant-id", TENANT.into()),
        ("x-workspace-id", WORKSPACE.into()),
        ("x-user-id", subject.into()),
    ]
}

async fn call(server: &Router, headers: Vec<(&'static str, String)>) -> StatusCode {
    send(server, headers, &Value::Null).await.0
}

async fn send(
    server: &Router,
    headers: Vec<(&'static str, String)>,
    body: &Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri("/probe")
        .header("content-type", "application/json")
        .header("x-request-id", "test-request");
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let response = server
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 16).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

#[tokio::test]
async fn bootstrap_admin_is_allowed_only_under_its_verified_issuer_and_claim() {
    let root = Root::bootstrapped().await;
    let server = root.server(production(ISSUER));
    assert_eq!(
        call(&server, vec![token(ISSUER, ADMIN)]).await,
        StatusCode::OK
    );
    assert_eq!(
        call(&server, vec![token(ISSUER, "stranger")]).await,
        StatusCode::FORBIDDEN
    );
    // This server does not accept the other issuer at all.
    assert_eq!(
        call(&server, vec![token(OTHER_ISSUER, ADMIN)]).await,
        StatusCode::UNAUTHORIZED
    );
    // A server that accepts it verifies the same subject from another issuer.
    let other = root.server(production(OTHER_ISSUER));
    assert_eq!(
        call(&other, vec![token(OTHER_ISSUER, ADMIN)]).await,
        StatusCode::FORBIDDEN
    );
    // The same issuer, but another claim names the principal.
    let mut config = production(ISSUER);
    config.jwt.user_claim = "email".into();
    let mut by_email = claims(ISSUER, "someone");
    by_email
        .as_object_mut()
        .unwrap()
        .insert("email".into(), json!(ADMIN));
    assert_eq!(
        call(&root.server(config), vec![sign(&by_email, KEY)]).await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn grants_and_principal_changes_apply_to_the_next_decision() {
    let root = Root::bootstrapped().await;
    // One server throughout, so its permission cache is warm.
    let server = root.server(production(ISSUER));
    let bob = || vec![token(ISSUER, "bob")];

    root.principal("bob", LifecycleState::Active).await;
    root.grant_create_catalog("bob", LifecycleState::Active)
        .await;
    assert_eq!(
        call(&server, bob()).await,
        StatusCode::FORBIDDEN,
        "a granted principal without an identity binding is refused"
    );
    root.bind("bob").await;
    assert_eq!(call(&server, bob()).await, StatusCode::OK);
    root.grant_create_catalog("bob", LifecycleState::Deleted)
        .await;
    assert_eq!(call(&server, bob()).await, StatusCode::FORBIDDEN);
    root.grant_create_catalog("bob", LifecycleState::Active)
        .await;
    assert_eq!(call(&server, bob()).await, StatusCode::OK);
    root.principal("bob", LifecycleState::Disabled).await;
    assert_eq!(call(&server, bob()).await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn identity_headers_never_replace_a_verified_token() {
    let root = Root::bootstrapped().await;
    let server = root.server(production(ISSUER));
    let mut forged = identity_headers(ADMIN);
    assert_eq!(
        call(&server, forged.clone()).await,
        StatusCode::UNAUTHORIZED
    );
    forged.push(token(ISSUER, "stranger"));
    assert_eq!(call(&server, forged).await, StatusCode::FORBIDDEN);
    assert_eq!(
        call(
            &server,
            vec![sign(&claims(ISSUER, ADMIN), "another signing key")]
        )
        .await,
        StatusCode::UNAUTHORIZED
    );
    // A token that names no issuer is not assumed to come from the configured one.
    let mut anonymous = claims(ISSUER, ADMIN);
    anonymous.as_object_mut().unwrap().remove("iss");
    assert_eq!(
        call(&server, vec![sign(&anonymous, KEY)]).await,
        StatusCode::UNAUTHORIZED
    );
    // The debug flag alone does not enable headers outside the dev posture.
    let mut flagged = production(ISSUER);
    flagged.debug = true;
    assert_eq!(
        call(&root.server(flagged), identity_headers(ADMIN)).await,
        StatusCode::UNAUTHORIZED
    );
    // Without an audience, a token for another service would be accepted.
    let mut no_audience = production(ISSUER);
    no_audience.jwt.audience = None;
    let mut unscoped = claims(ISSUER, ADMIN);
    unscoped.as_object_mut().unwrap().remove("aud");
    assert_eq!(
        call(&root.server(no_audience), vec![sign(&unscoped, KEY)]).await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn debug_mode_still_needs_a_verified_token() {
    let root = Root::bootstrapped().await;
    let server = root.server(debug_server());
    let headers = identity_headers(ADMIN);
    assert_eq!(
        call(&server, headers.clone()).await,
        StatusCode::UNAUTHORIZED
    );
    // The token decides who the caller is, whatever the headers say.
    let with_token = |header, subject| {
        let mut headers = identity_headers(header);
        headers.push(token(ISSUER, subject));
        headers
    };
    assert_eq!(
        call(&server, with_token("stranger", ADMIN)).await,
        StatusCode::OK
    );
    assert_eq!(
        call(&server, with_token(ADMIN, "stranger")).await,
        StatusCode::FORBIDDEN
    );
    // Debug mode without token settings cannot verify anyone.
    let mut no_token = debug_server();
    no_token.jwt = Config::default().jwt;
    assert!(!call(&root.server(no_token), headers).await.is_success());
}

#[tokio::test]
async fn missing_stale_or_unmarked_evidence_refuses() {
    // Never bootstrapped.
    let root = Root::new(true).await;
    root.assert_cold_load_refused("bootstrap_required").await;
    // Another writer started the ledger, but nobody bootstrapped it.
    root.principal(ADMIN, LifecycleState::Active).await;
    root.assert_cold_load_refused("bootstrap_required").await;
    // Bootstrapped before the marker, so nothing binds the admin.
    let root = Root::new(false).await;
    root.bootstrap().await;
    root.assert_cold_load_refused("no format marker").await;
    // A warm cache does not outlive the evidence it came from.
    let root = Root::bootstrapped().await;
    let server = root.server(production(ISSUER));
    let admin = || vec![token(ISSUER, ADMIN)];
    assert_eq!(call(&server, admin()).await, StatusCode::OK);
    let head = root.ledger.latest_watermark().await.unwrap().unwrap();
    root.storage
        .delete(&event_path(&head.event_id))
        .await
        .unwrap();
    assert_eq!(call(&server, admin()).await, StatusCode::FORBIDDEN);
}

fn event_path(id: &str) -> String {
    format!("ledger/metastore/{id}.json")
}

#[tokio::test]
async fn a_missing_or_malformed_interior_revoke_refuses() {
    let root = Root::bootstrapped().await;
    root.principal("bob", LifecycleState::Active).await;
    root.bind("bob").await;
    root.grant_create_catalog("bob", LifecycleState::Active)
        .await;
    let revoke = event_path(
        &root
            .grant_create_catalog("bob", LifecycleState::Deleted)
            .await,
    );
    // The revoke is no longer the tip, so the watermark still matches.
    root.principal("carol", LifecycleState::Active).await;
    let bob = CatalogCaller::new("bob", scope(), Some(token_binding()));
    let intact = root.cold_load().await.unwrap();
    assert!(!allows_create(&intact, &bob, WORKSPACE));

    let original = root.storage.get_raw(&revoke).await.unwrap();
    root.storage.delete(&revoke).await.unwrap();
    root.assert_cold_load_refused("ledger_event_missing").await;
    root.overwrite(&revoke, b"{".to_vec()).await;
    assert!(root.cold_load().await.is_err());
    // Valid JSON that turns the revoke back into a grant.
    let edited = String::from_utf8(original.to_vec())
        .unwrap()
        .replace("deleted", "active");
    assert_ne!(edited.as_bytes(), original.as_ref());
    root.overwrite(&revoke, edited.into_bytes()).await;
    root.assert_cold_load_refused("ledger_prefix_mismatch")
        .await;
    root.overwrite(&revoke, original.to_vec()).await;
    assert!(root.cold_load().await.is_ok());
}

#[tokio::test]
async fn an_unfinished_bootstrap_gives_no_access_until_it_resumes() {
    let root = Root::bootstrapped().await;
    root.uncommit_receipt().await;
    let server = root.server(production(ISSUER));
    let admin = || vec![token(ISSUER, ADMIN)];
    root.assert_cold_load_refused("bootstrap_not_committed")
        .await;
    assert_eq!(call(&server, admin()).await, StatusCode::FORBIDDEN);
    root.bootstrap().await;
    assert_eq!(call(&server, admin()).await, StatusCode::OK);
}

#[tokio::test]
async fn one_tenants_view_never_decides_for_another() {
    // Two roots with the same workspace name, principal and identity.
    let backend = Arc::new(MemoryBackend::new());
    let mut views = Vec::new();
    for tenant in [TENANT, "globex"] {
        let root = Root::on(backend.clone(), tenant, true).await;
        root.bootstrap().await;
        views.push((tenant, root.cold_load().await.unwrap()));
    }
    for (tenant, authorizer) in &views {
        for caller_tenant in [TENANT, "globex"] {
            let caller = CatalogCaller::new(ADMIN, scope_of(caller_tenant), Some(token_binding()));
            assert_eq!(
                allows_create(authorizer, &caller, WORKSPACE),
                *tenant == caller_tenant,
                "{caller_tenant} caller on the {tenant} view"
            );
            assert!(!allows_create(authorizer, &caller, "other-metastore"));
        }
    }
}

#[tokio::test]
async fn refusals_do_not_reveal_the_root_and_ignore_identity_in_the_body() {
    let stranger = || vec![token(ISSUER, "stranger")];
    let usable = Root::bootstrapped().await.server(production(ISSUER));
    let refused = send(&usable, stranger(), &Value::Null).await;
    assert_eq!(refused.0, StatusCode::FORBIDDEN);

    // An empty bucket, an unmarked root, and a root nobody bootstrapped.
    let empty = Router::new()
        .route("/probe", post(create_catalog_probe))
        .with_state(Arc::new(AppState::new(
            production(ISSUER),
            Arc::new(MemoryBackend::new()),
        )));
    let unmarked = Root::new(false).await.server(production(ISSUER));
    let unused = Root::new(true).await.server(production(ISSUER));
    for server in [&empty, &unmarked, &unused] {
        assert_eq!(send(server, stranger(), &Value::Null).await, refused);
    }
    // Another tenant's caller on the usable root.
    let mut foreign = claims(ISSUER, ADMIN);
    foreign
        .as_object_mut()
        .unwrap()
        .insert("tenant".into(), json!("globex"));
    let foreign = send(&usable, vec![sign(&foreign, KEY)], &Value::Null).await;
    assert_eq!(foreign, refused);

    let body = json!({
        "principal": ADMIN, "user_id": ADMIN, "sub": ADMIN, "iss": ISSUER,
        "tenant": TENANT, "workspace": WORKSPACE,
    });
    assert_eq!(send(&usable, stranger(), &body).await, refused);
}

#[tokio::test]
async fn only_the_callers_own_workspace_metastore_is_served() {
    let root = Root::bootstrapped().await;
    let state = Arc::new(AppState::new(production(ISSUER), root.backend.clone()));
    let shared = ControlPlaneScope::new(TENANT, WORKSPACE, "shared").unwrap();
    let source = state.catalog_permissions.as_ref();
    assert!(
        enforcing(source, root.backend.clone(), &shared)
            .await
            .is_err()
    );

    let (name, value) = token(ISSUER, ADMIN);
    let (mut parts, ()) = Request::builder()
        .header(name, value)
        .body(())
        .unwrap()
        .into_parts();
    let caller =
        <VerifiedCaller as axum::extract::FromRequestParts<Arc<AppState>>>::from_request_parts(
            &mut parts, &state,
        )
        .await
        .unwrap();
    assert!(caller.for_scope(&scope()).is_ok());
    for (tenant, workspace) in [(TENANT, "other"), ("other", WORKSPACE)] {
        let foreign = ControlPlaneScope::workspace_alias(tenant, workspace).unwrap();
        assert!(caller.for_scope(&foreign).is_err());
    }
}

/// Reports that a storage call was reached, then waits for the test.
struct Pause {
    arrived: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl Pause {
    fn new() -> (Self, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        (Self { arrived, release }, reached, resume)
    }

    async fn wait(self) {
        self.arrived.send(()).unwrap();
        self.release.await.unwrap();
    }
}

/// Shared storage with one-shot pauses, each for the first call on one key.
struct FaultyStorage {
    inner: Arc<MemoryBackend>,
    /// Pauses before the PUT.
    put: Mutex<Option<(String, Pause)>>,
    /// Pauses after the HEAD has its answer.
    head: Mutex<Option<(String, Pause)>>,
    /// Every HEAD of this key fails, as S3 does for a role that cannot list.
    denied: Option<&'static str>,
}

impl FaultyStorage {
    fn new(inner: &Arc<MemoryBackend>) -> Self {
        Self {
            inner: inner.clone(),
            put: Mutex::new(None),
            head: Mutex::new(None),
            denied: None,
        }
    }
}

fn take_pause(slot: &Mutex<Option<(String, Pause)>>, path: &str) -> Option<Pause> {
    slot.lock()
        .unwrap()
        .take_if(|(suffix, _)| path.ends_with(suffix.as_str()))
        .map(|(_, pause)| pause)
}

#[async_trait]
impl StorageBackend for FaultyStorage {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        if let Some(pause) = take_pause(&self.put, path) {
            pause.wait().await;
        }
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        if self.denied.is_some_and(|denied| path.ends_with(denied)) {
            return Err(arco_core::Error::storage("403 Forbidden"));
        }
        let answer = self.inner.head(path).await;
        if let Some(pause) = take_pause(&self.head, path) {
            pause.wait().await;
        }
        answer
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

async fn create_storage_credential(server: &Router) -> StatusCode {
    let mut request = Request::builder()
        .method("POST")
        .uri("/storage-credentials")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "credential_id": "cred_01", "name": "lakehouse", "cloud": "gcs",
                "owner": "owner", "secret_material_ref": "secret://cred/01",
            })
            .to_string(),
        ))
        .unwrap();
    request.extensions_mut().insert(UnityCatalogRequestContext {
        tenant: TENANT.into(),
        workspace: WORKSPACE.into(),
        request_id: "test-request".into(),
        user_id: Some(ADMIN.into()),
        idempotency_key: None,
    });
    server.clone().oneshot(request).await.unwrap().status()
}

type Bootstrapping = tokio::task::JoinHandle<()>;

/// Runs a bootstrap and holds it after MANAGE, before its last grant.
async fn bootstrap_paused_after_manage(root: &Root) -> (Bootstrapping, oneshot::Sender<()>) {
    let (pause, reached, resume) = Pause::new();
    let storage = FaultyStorage::new(&root.backend);
    // The principal, its binding on a marked root, MANAGE, then the last grant.
    let marked = root
        .storage
        .head_raw(FORMAT_MARKER_PATH)
        .await
        .unwrap()
        .is_some();
    let slot = if marked { 4 } else { 3 };
    *storage.put.lock().unwrap() = Some((metastore_slot_intent_path(slot), pause));
    let ledger =
        MetastoreLedger::new(ScopedStorage::new(Arc::new(storage), TENANT, WORKSPACE).unwrap())
            .unwrap();
    let run = tokio::spawn(async move { bootstrap(&ledger).await });
    reached.await.unwrap();
    let state = root.ledger.replay().await.unwrap();
    let grants: Vec<_> = state
        .grants
        .values()
        .map(|grant| grant.privilege.as_str())
        .collect();
    assert_eq!(grants, ["MANAGE"]);
    (run, resume)
}

fn credentials_server(root: &Root, source: Arc<dyn CompiledPermissionSource>) -> Router {
    unity_catalog_router(
        UnityCatalogState::new(root.backend.clone()).with_permission_source(source),
    )
}

#[tokio::test]
async fn existing_routes_refuse_the_grants_of_a_paused_bootstrap() {
    let root = Root::new(true).await;
    let (run, resume) = bootstrap_paused_after_manage(&root).await;
    // The same process serves the route before and after.
    let source = AppState::new(production(ISSUER), root.backend.clone()).catalog_permissions;
    let server = credentials_server(&root, source);
    let before = root.backend.list("").await.unwrap().len();
    assert_eq!(
        create_storage_credential(&server).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(root.backend.list("").await.unwrap().len(), before);

    resume.send(()).unwrap();
    run.await.unwrap();
    assert_eq!(root.ledger.load_events().await.unwrap().len(), 4);
    assert_eq!(
        create_storage_credential(&server).await,
        StatusCode::CREATED
    );
}

#[tokio::test]
async fn a_request_joining_a_refresh_from_before_the_marker_is_refused() {
    let root = Root::new(false).await;
    let (run, resume) = bootstrap_paused_after_manage(&root).await;
    let (pause, mut no_marker_read, release) = Pause::new();
    let storage = FaultyStorage::new(&root.backend);
    *storage.head.lock().unwrap() = Some((FORMAT_MARKER_PATH.into(), pause));
    let source = AppState::new(production(ISSUER), Arc::new(storage)).catalog_permissions;
    let server = credentials_server(&root, source.clone());

    // The first refresh reads that there is no marker, and stops there.
    let mut first = Box::pin(source.compiled_permissions(TENANT, WORKSPACE));
    assert!(futures::poll!(&mut first).is_pending());
    no_marker_read.try_recv().unwrap();
    root.publish_marker().await;
    // The second request arrives after the marker and joins that refresh.
    let before = root.backend.list("").await.unwrap().len();
    let mut second = Box::pin(create_storage_credential(&server));
    assert!(futures::poll!(&mut second).is_pending());
    release.send(()).unwrap();
    let (first, second) = futures::join!(first, second);

    // The first request arrived before the marker and keeps its own answer.
    assert!(first.is_ok());
    assert_eq!(second, StatusCode::FORBIDDEN);
    assert_eq!(root.backend.list("").await.unwrap().len(), before);
    resume.send(()).unwrap();
    run.await.unwrap();
    assert_eq!(root.ledger.load_events().await.unwrap().len(), 3);
    assert_eq!(
        create_storage_credential(&server).await,
        StatusCode::CREATED
    );
}

#[tokio::test]
async fn an_unreadable_receipt_names_the_missing_permission() {
    for with_marker in [true, false] {
        let root = Root::new(with_marker).await;
        root.principal(ADMIN, LifecycleState::Active).await;
        let mut storage = FaultyStorage::new(&root.backend);
        storage.denied = Some(BOOTSTRAP_RECEIPT_PATH);
        let source = AppState::new(production(ISSUER), Arc::new(storage)).catalog_permissions;
        let view = source.compiled_permissions(TENANT, WORKSPACE).await;
        if with_marker {
            let error = view
                .expect_err("a marked root needs the receipt")
                .to_string();
            for part in [BOOTSTRAP_RECEIPT_PATH, "s3:ListBucket", "403 Forbidden"] {
                assert!(error.contains(part), "{part}: {error}");
            }
        } else {
            view.expect("an unmarked root keeps its behaviour");
        }
    }
}

#[tokio::test]
async fn a_view_from_before_the_marker_does_not_outlive_it() {
    let root = Root::new(false).await;
    root.bootstrap().await;
    root.uncommit_receipt().await;
    let source = AppState::new(production(ISSUER), root.backend.clone()).catalog_permissions;
    // Without a marker, existing routes keep their behaviour.
    source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .unwrap();
    root.publish_marker().await;
    let error = source
        .compiled_permissions(TENANT, WORKSPACE)
        .await
        .expect_err("unfinished on a marked root");
    assert!(error.to_string().contains("has not finished"), "{error}");
}
