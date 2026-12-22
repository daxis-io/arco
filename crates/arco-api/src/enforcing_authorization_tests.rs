//! Enforcing authorization from a signed token to a decision.
//!
//! Each case uses the real authentication middleware, the server's own
//! permission source, and a ledger that `bootstrap_metastore` wrote. No route
//! enforces yet, so a probe handler stands in for one.

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_catalog::authz::access::CatalogOperation;
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::enforce::AccessRequest;
use arco_catalog::authz::formats::{
    FormatCapabilityMarkerV1, MarkerAttestation, publish_format_marker,
};
use arco_catalog::authz::securable::SecurableChain;
use arco_catalog::authz::visibility::ResolvedPath;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::ledger::bootstrap::BootstrapSpec;
use arco_catalog::metastore::ledger::protocol::{LedgerDrainAttestation, activate_ledger_protocol};
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_core::{ControlPlaneScope, ScopedStorage};
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::routing::post;
use chrono::Utc;
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::config::{Config, Posture};
use crate::context::{
    DEBUG_IDENTITY_CLAIM, DEBUG_IDENTITY_ISSUER, VerifiedCaller, auth_middleware,
};
use crate::server::AppState;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const ISSUER: &str = "https://issuer.example";
const OTHER_ISSUER: &str = "https://other.example";
const AUDIENCE: &str = "arco";
const KEY: &str = "enforcing-authorization-test-signing-key";
const ADMIN: &str = "admin";

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias(TENANT, WORKSPACE).unwrap()
}

fn token_binding() -> IdentityBinding {
    IdentityBinding::new(ISSUER, "sub")
}

struct Root {
    backend: Arc<MemoryBackend>,
    storage: ScopedStorage,
    ledger: MetastoreLedger,
}

impl Root {
    /// A root with an active ledger protocol, and a marker when `marked`.
    async fn new(marked: bool) -> Self {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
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
        if marked {
            let marker = FormatCapabilityMarkerV1::new(
                storage.scope(),
                MarkerAttestation {
                    attested_by: "operator".into(),
                    drain_attestation: "new root without writers".into(),
                    attested_at_ms: 1,
                },
            )
            .unwrap();
            publish_format_marker(&storage, &marker).await.unwrap();
        }
        let ledger = MetastoreLedger::new(storage.clone()).unwrap();
        Self {
            backend,
            storage,
            ledger,
        }
    }

    async fn bootstrap(&self, binding: IdentityBinding) {
        let spec = BootstrapSpec {
            principal: ADMIN.into(),
            break_glass: Vec::new(),
            probe_principals: Vec::new(),
            starter_grants: Vec::new(),
            identity_cut: None,
            binding: Some(binding),
        };
        self.ledger
            .bootstrap_metastore(&spec, "operator", false)
            .await
            .unwrap();
    }

    async fn bootstrapped() -> Self {
        let root = Self::new(true).await;
        root.bootstrap(token_binding()).await;
        root
    }

    async fn append(&self, mutation: MetastoreMutation) {
        let sequence = self
            .ledger
            .latest_watermark()
            .await
            .unwrap()
            .map_or(1, |head| head.sequence + 1);
        let event =
            MetastoreEvent::new_scoped(&scope(), ulid::Ulid::new().to_string(), sequence, mutation);
        self.ledger.append_owned(&event).await.unwrap();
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

    async fn grant_create_catalog(&self, id: &str, lifecycle_state: LifecycleState) {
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
        .await;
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

/// What an enforcing create route does before it touches catalog state.
async fn create_catalog_probe(
    State(state): State<Arc<AppState>>,
    caller: VerifiedCaller,
) -> StatusCode {
    let scope = scope();
    let caller = match caller.for_scope(&scope) {
        Ok(caller) => caller,
        Err(error) => return error.status(),
    };
    let Ok(authorizer) = state.catalog_permissions.enforcing_authorizer(&scope).await else {
        return StatusCode::SERVICE_UNAVAILABLE;
    };
    let request = AccessRequest::new(
        CatalogOperation::CreateCatalog {
            custom_storage_root: false,
        },
        ResolvedPath::found(SecurableChain::metastore(scope.metastore_id(), None)),
        "probe",
    );
    if authorizer.authorize(&caller, &request).is_allowed() {
        StatusCode::OK
    } else {
        StatusCode::FORBIDDEN
    }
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

fn debug_server() -> Config {
    Config {
        debug: true,
        posture: Posture::Dev,
        ..Config::default()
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
    let mut request = Request::builder().method("POST").uri("/probe");
    for (name, value) in headers {
        request = request.header(name, value);
    }
    server
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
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
async fn debug_identity_is_separate_from_every_token_identity() {
    // A debug server cannot act as an admin bound to a token issuer.
    let root = Root::bootstrapped().await;
    assert_eq!(
        call(&root.server(debug_server()), identity_headers(ADMIN)).await,
        StatusCode::FORBIDDEN
    );
    // A debug root works in debug mode only.
    let root = Root::new(true).await;
    root.bootstrap(IdentityBinding::new(
        DEBUG_IDENTITY_ISSUER,
        DEBUG_IDENTITY_CLAIM,
    ))
    .await;
    assert_eq!(
        call(&root.server(debug_server()), identity_headers(ADMIN)).await,
        StatusCode::OK
    );
    assert_eq!(
        call(&root.server(production(ISSUER)), vec![token(ISSUER, ADMIN)]).await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn missing_stale_or_unmarked_evidence_refuses() {
    let admin = || vec![token(ISSUER, ADMIN)];
    // Never bootstrapped.
    let root = Root::new(true).await;
    assert_eq!(
        call(&root.server(production(ISSUER)), admin()).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Bootstrapped before the marker, so nothing binds the admin.
    let root = Root::new(false).await;
    root.bootstrap(token_binding()).await;
    assert_eq!(
        call(&root.server(production(ISSUER)), admin()).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // A warm cache does not outlive the evidence it came from.
    let root = Root::bootstrapped().await;
    let server = root.server(production(ISSUER));
    assert_eq!(call(&server, admin()).await, StatusCode::OK);
    let head = root.ledger.latest_watermark().await.unwrap().unwrap();
    root.storage
        .delete(&format!("ledger/metastore/{}.json", head.event_id))
        .await
        .unwrap();
    assert_eq!(
        call(&server, admin()).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn only_the_callers_own_workspace_metastore_is_served() {
    let root = Root::bootstrapped().await;
    let state = Arc::new(AppState::new(
        production(ISSUER),
        root.backend.clone() as Arc<dyn StorageBackend>,
    ));
    let shared = ControlPlaneScope::new(TENANT, WORKSPACE, "shared").unwrap();
    assert!(
        state
            .catalog_permissions
            .enforcing_authorizer(&shared)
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
