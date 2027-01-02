//! Object authorization of the transaction service's catalog operations.
//!
//! `ApplyCatalogDdl` and catalog participants of `CommitRootTransaction` need
//! the privileges of the native table routes. A refused request leaves every
//! stored object unchanged, including idempotency claims. The gRPC cases are in
//! `src/grpc_transactions_tests.rs`.

#![allow(clippy::expect_used)]
#![allow(missing_docs)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::body::to_bytes;
use axum::http::StatusCode;
use bytes::Bytes;
use prost::Message;
use serde_json::Value;
use tower::ServiceExt;

use arco_catalog::CatalogReader;
use arco_catalog::metastore::projections::ProjectionRegistry;
use arco_catalog::metastore::publish::publish_current_metastore_projection;
use arco_core::ScopedStorage;
use arco_core::catalog_paths::{CatalogDomain, CatalogPaths};
use arco_core::control_plane_transactions::{
    ControlPlaneTxDomain, ControlPlaneTxPaths, ControlPlaneTxRecord, ControlPlaneTxStatus,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_proto::arco::catalog::v1::catalog_ddl_operation;
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, ApplyCatalogDdlResponse, CommitRootTransactionRequest, DomainMutation,
    domain_mutation,
};

#[path = "support/control_plane_transactions.rs"]
mod support;
#[path = "support/transaction_runs.rs"]
mod transaction_runs;

use support::catalog_grants::{
    grant_named as grant, grant_named_again as grant_again, publish_marker, register_table,
    revoke_named as revoke, seed_metastore_admin, seed_named_securable as seed_securable,
    seed_principal, seed_schema, seed_table_fixture, store_cut,
};
use support::{
    SCHEMA, USER, catalog_create_catalog_request, catalog_create_schema_request,
    catalog_drop_table_request, catalog_rename_table_request, catalog_request,
    catalog_update_table_request, load_idempotency_record, root_request, scoped_storage,
    test_router_with_backend,
};

const APPLY: &str = "/api/v1/transactions/applyCatalogDdl";
const ROOT: &str = "/api/v1/transactions/commitRootTransaction";
const ADMIN: &str = "fixture-admin";
const TABLE: &str = "orders";

/// How a catalog operation reaches the shared executor over HTTP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Surface {
    Apply,
    Root,
}

const SURFACES: [Surface; 2] = [Surface::Apply, Surface::Root];

#[derive(Debug, PartialEq, Eq)]
struct Reply {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: Vec<u8>,
}

impl Reply {
    fn message(&self) -> String {
        serde_json::from_slice::<Value>(&self.body)
            .ok()
            .and_then(|body| body.get("message")?.as_str().map(str::to_string))
            .unwrap_or_default()
    }

    fn assert_forbidden(&self, message: &str, what: &str) {
        assert_eq!(self.status, StatusCode::FORBIDDEN, "{what}");
        assert_eq!(self.message(), message, "{what}");
    }

    fn assert_ok(&self, what: &str) {
        assert_eq!(self.status, StatusCode::OK, "{what}: {}", self.message());
    }
}

async fn post<T: Message>(
    router: &axum::Router,
    path: &str,
    message: &T,
    key: &str,
    user: Option<&str>,
) -> Result<Reply> {
    let lookup = path.contains("/transactions/get");
    let mut request = if lookup {
        support::protobuf_request_without_idempotency(path, message, "req-lookup")?
    } else {
        support::protobuf_request(path, message, key, &format!("req-{}", ulid::Ulid::new()))?
    };
    request.headers_mut().remove("X-User-Id");
    if let Some(user) = user {
        request.headers_mut().insert("X-User-Id", user.parse()?);
    }
    let response = router
        .clone()
        .oneshot(request)
        .await
        .map_err(|err| match err {})?;
    let status = response.status();
    let mut headers = axum::http::HeaderMap::new();
    if lookup {
        headers = response.headers().clone();
        // Quota decreases on every request, independently of the lookup.
        headers.remove("x-ratelimit-remaining");
    }
    let body = to_bytes(response.into_body(), usize::MAX).await?.to_vec();
    Ok(Reply {
        status,
        headers,
        body,
    })
}

async fn send(
    router: &axum::Router,
    surface: Surface,
    request: &ApplyCatalogDdlRequest,
    key: &str,
    user: Option<&str>,
) -> Result<Reply> {
    match surface {
        Surface::Apply => post(router, APPLY, request, key, user).await,
        Surface::Root => {
            let root = CommitRootTransactionRequest {
                mutations: vec![DomainMutation {
                    kind: request.ddl.clone().map(domain_mutation::Kind::Catalog),
                }],
            };
            post(router, ROOT, &root, key, user).await
        }
    }
}

/// The storage of the service under test. Each fault names a workspace path.
#[derive(Debug, Default)]
struct FaultBackend {
    inner: Arc<MemoryBackend>,
    /// Reads of this path fail.
    unreadable: Mutex<Option<String>>,
    /// Another request writes this object just before the service first does.
    late: Mutex<Option<(String, Bytes)>>,
}

#[async_trait]
impl StorageBackend for FaultBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let unreadable = self.unreadable.lock().expect("unreadable").clone();
        if unreadable.is_some_and(|suffix| path.ends_with(&suffix)) {
            return Err(arco_core::Error::storage("injected read failure"));
        }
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
        let late = self
            .late
            .lock()
            .expect("late")
            .take_if(|(suffix, _)| path.ends_with(suffix.as_str()));
        if let Some((_, bytes)) = late {
            self.inner.put(path, bytes, WritePrecondition::None).await?;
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
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

struct Fixture {
    /// The stored objects, without the faults the service meets.
    backend: Arc<dyn StorageBackend>,
    faults: Arc<FaultBackend>,
    storage: ScopedStorage,
    router: axum::Router,
    table_id: String,
}

impl Fixture {
    /// `default.fixture.orders`; [`USER`] may use the schema and `SELECT` from
    /// the table, and [`ADMIN`] administers the metastore.
    async fn new() -> Result<Self> {
        let faults = Arc::new(FaultBackend::default());
        let backend: Arc<dyn StorageBackend> = faults.inner.clone();
        let storage = scoped_storage(backend.clone());
        seed_table_fixture(&storage, SCHEMA, USER).await?;
        seed_metastore_admin(&storage, ADMIN).await?;
        let table_id = register_table(&storage, SCHEMA, TABLE, USER).await?;
        let router = test_router_with_backend(faults.clone());
        Ok(Self {
            backend,
            faults,
            storage,
            router,
            table_id,
        })
    }

    async fn table(&self, name: &str) -> Result<Option<arco_catalog::writer::Table>> {
        Ok(CatalogReader::new(self.storage.clone())
            .get_table_in_schema("default", SCHEMA, name)
            .await?)
    }

    /// Asserts that a request is refused with `message` and stores nothing.
    async fn assert_refused(
        &self,
        surface: Surface,
        request: &ApplyCatalogDdlRequest,
        key: &str,
        user: Option<&str>,
        message: &str,
    ) -> Result<()> {
        let what = format!("{surface:?} {key} as {user:?}");
        let before = store_cut(&self.backend).await?;
        let reply = send(&self.router, surface, request, key, user).await?;
        assert_eq!(reply.status, refusal_status(message), "{what}");
        assert_eq!(reply.message(), message, "{what}");
        assert_eq!(store_cut(&self.backend).await?, before, "{what} wrote");
        Ok(())
    }
}

fn update(description: &str) -> ApplyCatalogDdlRequest {
    catalog_update_table_request("", "", SCHEMA, TABLE, Some(description))
}

fn drop_table() -> ApplyCatalogDdlRequest {
    catalog_drop_table_request("", "", SCHEMA, TABLE)
}

struct Case {
    prefix: &'static str,
    request: ApplyCatalogDdlRequest,
    privilege: &'static str,
    object_type: &'static str,
    object_id: String,
}

impl Case {
    fn unmet(&self) -> String {
        if self.object_type == "TABLE" {
            return format!("{}:authz_absence_of_allow", self.prefix);
        }
        format!(
            "{}:authz_absence_of_allow:requires_{}_on_{}",
            self.prefix, self.privilege, self.object_type
        )
    }
}

fn cases(table_id: &str) -> Vec<Case> {
    let on_table = |prefix, request| Case {
        prefix,
        request,
        privilege: "MANAGE",
        object_type: "TABLE",
        object_id: table_id.to_string(),
    };
    vec![
        Case {
            prefix: "create_table_denied",
            request: catalog_request("", "", "created"),
            privilege: "CREATE_TABLE",
            object_type: "SCHEMA",
            object_id: format!("default.{SCHEMA}"),
        },
        on_table("update_table_denied", update("changed")),
        on_table("drop_table_denied", drop_table()),
    ]
}

/// Each operation: refused without a principal, for an unknown principal, with
/// only `SELECT`, and after its grant is revoked. The key a refusal used is
/// free, so the same request succeeds once the grant exists.
#[tokio::test]
async fn table_operations_need_their_grant() -> Result<()> {
    for surface in SURFACES {
        for index in 0..3 {
            let fixture = Fixture::new().await?;
            let case = cases(&fixture.table_id).swap_remove(index);
            let object = (case.object_type, case.object_id.as_str());
            let key = case.prefix;
            let unmet = case.unmet();

            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    key,
                    None,
                    &format!("{}:unauthenticated_principal", case.prefix),
                )
                .await?;
            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    key,
                    Some("stranger"),
                    if case.object_type == "TABLE" {
                        &unmet
                    } else {
                        "create_table_denied:authz_absence_of_allow:requires_USE_CATALOG_on_CATALOG"
                    },
                )
                .await?;
            // SELECT and the usage privileges only.
            fixture
                .assert_refused(surface, &case.request, key, Some(USER), &unmet)
                .await?;
            grant(&fixture.storage, USER, case.privilege, object).await?;
            revoke(&fixture.storage, USER, case.privilege, object).await?;
            fixture
                .assert_refused(surface, &case.request, key, Some(USER), &unmet)
                .await?;

            grant_again(&fixture.storage, USER, case.privilege, object, "restore").await?;
            let what = format!("{surface:?} {key}");
            send(&fixture.router, surface, &case.request, key, Some(USER))
                .await?
                .assert_ok(&what);
            let table = fixture.table(TABLE).await?;
            match index {
                0 => assert!(fixture.table("created").await?.is_some(), "{what}"),
                1 => assert_eq!(
                    table.context("updated table")?.description.as_deref(),
                    Some("changed")
                ),
                _ => assert!(table.is_none(), "{what}"),
            }
        }
    }
    Ok(())
}

/// Creating a catalog or schema and renaming a table: refused with nothing
/// written for a caller without the grant, and applied for one that has it.
#[tokio::test]
async fn catalog_schema_and_rename_operations_need_their_grant() -> Result<()> {
    for surface in SURFACES {
        for (prefix, request) in [
            (
                "create_catalog_denied",
                catalog_create_catalog_request("", "", "lake"),
            ),
            (
                "create_schema_denied",
                catalog_create_schema_request("", "", "default", "bronze"),
            ),
            (
                "rename_table_denied",
                catalog_rename_table_request("", "", "default", SCHEMA, TABLE, "renamed"),
            ),
        ] {
            let fixture = Fixture::new().await?;
            let denied = match prefix {
                "create_catalog_denied" => {
                    "authz_absence_of_allow:requires_CREATE_CATALOG_on_METASTORE"
                }
                "create_schema_denied" => {
                    "authz_absence_of_allow:requires_CREATE_SCHEMA_on_CATALOG"
                }
                _ => "authz_absence_of_allow",
            };
            for (user, reason) in [(Some(USER), denied), (None, "unauthenticated_principal")] {
                fixture
                    .assert_refused(
                        surface,
                        &request,
                        prefix,
                        user,
                        &format!("{prefix}:{reason}"),
                    )
                    .await?;
            }
            // The refusals left the key free.
            let what = format!("{surface:?} {prefix}");
            send(&fixture.router, surface, &request, prefix, Some(ADMIN))
                .await?
                .assert_ok(&what);
            if prefix == "rename_table_denied" {
                assert!(fixture.table(TABLE).await?.is_none(), "{what}");
                assert_eq!(
                    fixture.table("renamed").await?.context("renamed table")?.id,
                    fixture.table_id,
                    "{what}"
                );
            }
        }
    }
    Ok(())
}

/// A root is refused as a whole: an orchestration participant listed before the
/// refused catalog operation does not take effect either.
#[tokio::test]
async fn a_refused_catalog_operation_stops_the_whole_root() -> Result<()> {
    let fixture = Fixture::new().await?;
    transaction_runs::seed_runs(&fixture.storage, &["run-root"]).await?;
    let mut request = root_request("", "", "created", "run-root");
    request.mutations.reverse();

    let before = store_cut(&fixture.backend).await?;
    post(&fixture.router, ROOT, &request, "root-mixed", Some(USER))
        .await?
        .assert_forbidden(
            "create_table_denied:authz_absence_of_allow:requires_CREATE_TABLE_on_SCHEMA",
            "mixed root",
        );
    assert_eq!(store_cut(&fixture.backend).await?, before);

    let schema = format!("default.{SCHEMA}");
    grant(
        &fixture.storage,
        USER,
        "CREATE_TABLE",
        ("SCHEMA", schema.as_str()),
    )
    .await?;
    post(&fixture.router, ROOT, &request, "root-mixed", Some(USER))
        .await?
        .assert_ok("mixed root");
    assert!(fixture.table("created").await?.is_some());
    Ok(())
}

/// Replaying another principal's applied request, key and all, gives an
/// unauthorized caller the refusal of an unused key, so it does not learn that
/// the key was used.
#[tokio::test]
async fn an_unauthorized_replay_does_not_disclose_the_outcome() -> Result<()> {
    for surface in SURFACES {
        for index in 0..3 {
            let fixture = Fixture::new().await?;
            let case = cases(&fixture.table_id).swap_remove(index);
            send(
                &fixture.router,
                surface,
                &case.request,
                "applied",
                Some(ADMIN),
            )
            .await?
            .assert_ok(case.prefix);

            let unmet = case.unmet();
            let anonymous = format!("{}:unauthenticated_principal", case.prefix);
            for key in ["applied", "unused"] {
                for (user, message) in [(Some(USER), &unmet), (None, &anonymous)] {
                    fixture
                        .assert_refused(surface, &case.request, key, user, message)
                        .await?;
                }
            }
        }
    }
    Ok(())
}

/// A table's manager can retry a drop that applied, though the name no longer
/// resolves. After the name is reused, the retry still returns the first
/// outcome to them, and is refused for a manager of only the new table.
#[tokio::test]
async fn a_drop_retry_is_authorized_on_the_table_it_dropped() -> Result<()> {
    let fixture = Fixture::new().await?;
    grant(
        &fixture.storage,
        USER,
        "MANAGE",
        ("TABLE", &fixture.table_id),
    )
    .await?;
    let first = send(
        &fixture.router,
        Surface::Apply,
        &drop_table(),
        "drop",
        Some(USER),
    )
    .await?;
    first.assert_ok("drop");
    let receipt = ApplyCatalogDdlResponse::decode(first.body.as_slice())?.receipt;
    assert!(receipt.is_some());

    let assert_replays = |reply: Reply| -> Result<()> {
        reply.assert_ok("drop retry");
        assert_eq!(
            ApplyCatalogDdlResponse::decode(reply.body.as_slice())?.receipt,
            receipt
        );
        Ok(())
    };
    assert_replays(
        send(
            &fixture.router,
            Surface::Apply,
            &drop_table(),
            "drop",
            Some(USER),
        )
        .await?,
    )?;

    let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
    assert_replays(
        send(
            &fixture.router,
            Surface::Apply,
            &drop_table(),
            "drop",
            Some(USER),
        )
        .await?,
    )?;

    seed_newcomer(&fixture.storage, &replacement).await?;
    fixture
        .assert_refused(
            Surface::Apply,
            &drop_table(),
            "drop",
            Some(NEWCOMER),
            BODY_CONFLICT,
        )
        .await?;
    assert_eq!(
        fixture.table(TABLE).await?.context("replacement")?.id,
        replacement
    );
    Ok(())
}

const NEWCOMER: &str = "newcomer";

/// The answer to a used key. A caller who may make the request they send gets it
/// also when the key was used for an object they may not manage.
const BODY_CONFLICT: &str = "Idempotency-Key already used with different request body";

/// The status that the refusal `message` has.
fn refusal_status(message: &str) -> StatusCode {
    if message == BODY_CONFLICT {
        StatusCode::CONFLICT
    } else {
        StatusCode::FORBIDDEN
    }
}

/// A principal who may manage only `table_id`.
async fn seed_newcomer(storage: &ScopedStorage, table_id: &str) -> Result<()> {
    let schema = format!("default.{SCHEMA}");
    seed_principal(storage, NEWCOMER).await?;
    for (privilege, object) in [
        ("USE_CATALOG", ("CATALOG", "default")),
        ("USE_SCHEMA", ("SCHEMA", schema.as_str())),
        ("MANAGE", ("TABLE", table_id)),
    ] {
        grant(storage, NEWCOMER, privilege, object).await?;
    }
    Ok(())
}

/// The idempotency key of the catalog claim that `key` makes on `surface`.
fn catalog_key(surface: Surface, key: &str) -> String {
    match surface {
        Surface::Apply => key.to_string(),
        Surface::Root => format!("root:{key}:catalog"),
    }
}

/// The states an earlier claim can be found in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimState {
    Visible,
    InProgress,
    RepairPending,
    /// In progress, from a version that did not record what it was authorized on.
    Unrecorded,
    Malformed,
}

impl Fixture {
    async fn put(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
        self.storage
            .put_raw(path, Bytes::from(bytes), WritePrecondition::None)
            .await?;
        Ok(())
    }

    /// Rewrites an applied claim to `state`. Returns its transaction ID.
    async fn rewrite_claim(
        &self,
        domain: ControlPlaneTxDomain,
        key: &str,
        state: ClaimState,
    ) -> Result<String> {
        let mut claim = load_idempotency_record(self.backend.clone(), domain, key).await?;
        let claim_path = ControlPlaneTxPaths::idempotency(domain, key);
        if state == ClaimState::Malformed {
            self.put(&claim_path, b"{\"txId\": 7}".to_vec()).await?;
        } else if state != ClaimState::Visible {
            let record_path = ControlPlaneTxPaths::record(domain, &claim.tx_id);
            let mut record: ControlPlaneTxRecord<Value> =
                serde_json::from_slice(&self.storage.get_raw(&record_path).await?)?;
            record.status = ControlPlaneTxStatus::Prepared;
            record.repair_pending = state == ClaimState::RepairPending;
            record.visible_at = None;
            record.result = None;
            self.put(&record_path, serde_json::to_vec(&record)?).await?;
            claim.visible_at = None;
            claim.tx_record = None;
            if state == ClaimState::Unrecorded {
                claim.catalog_scope = None;
            }
            self.put(&claim_path, serde_json::to_vec(&claim)?).await?;
        }
        Ok(claim.tx_id)
    }
}

/// A caller who may manage only the replacement of a dropped table gets one
/// refusal for the used key, whatever state the claim is in. Callers who may
/// not manage the replacement either get the same one.
#[tokio::test]
async fn a_claim_on_another_table_discloses_no_state() -> Result<()> {
    for surface in SURFACES {
        for state in [
            ClaimState::Visible,
            ClaimState::InProgress,
            ClaimState::RepairPending,
            ClaimState::Unrecorded,
            ClaimState::Malformed,
        ] {
            let what = format!("{surface:?} {state:?}");
            let fixture = Fixture::new().await?;
            send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN))
                .await?
                .assert_ok(&what);
            let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
            seed_newcomer(&fixture.storage, &replacement).await?;
            let tx_id = fixture
                .rewrite_claim(
                    ControlPlaneTxDomain::Catalog,
                    &catalog_key(surface, "drop"),
                    state,
                )
                .await?;

            fixture
                .assert_refused(
                    surface,
                    &drop_table(),
                    "drop",
                    Some(NEWCOMER),
                    BODY_CONFLICT,
                )
                .await?;
            for (user, reason) in [
                (None, "unauthenticated_principal"),
                (Some("stranger"), "authz_absence_of_allow"),
                (Some(USER), "authz_absence_of_allow"),
            ] {
                let message = format!("drop_table_denied:{reason}");
                for key in ["drop", "unused"] {
                    fixture
                        .assert_refused(surface, &drop_table(), key, user, &message)
                        .await?;
                }
            }

            // An administrator still learns the state of the claim.
            if surface == Surface::Apply
                && matches!(state, ClaimState::InProgress | ClaimState::Unrecorded)
            {
                let reply =
                    send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN)).await?;
                assert_eq!(reply.status, StatusCode::CONFLICT, "{what}");
                assert!(reply.message().contains(&tx_id), "{what}");
            }
            assert_eq!(
                fixture.table(TABLE).await?.context("replacement")?.id,
                replacement,
                "{what}"
            );
        }
    }
    Ok(())
}

/// A used key gives a caller who may not manage its table the same refusal for
/// the matching request and for a different body. A caller who may still gets
/// the conflict.
#[tokio::test]
async fn a_refused_key_does_not_tell_whether_the_body_matches() -> Result<()> {
    for surface in SURFACES {
        for state in [
            ClaimState::Visible,
            ClaimState::InProgress,
            ClaimState::RepairPending,
            ClaimState::Unrecorded,
            ClaimState::Malformed,
        ] {
            let what = format!("{surface:?} {state:?}");
            let fixture = Fixture::new().await?;
            send(
                &fixture.router,
                surface,
                &update("changed"),
                "used",
                Some(ADMIN),
            )
            .await?
            .assert_ok(&what);
            send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN))
                .await?
                .assert_ok(&what);
            let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
            seed_newcomer(&fixture.storage, &replacement).await?;
            fixture
                .rewrite_claim(
                    ControlPlaneTxDomain::Catalog,
                    &catalog_key(surface, "used"),
                    state,
                )
                .await?;

            for body in ["changed", "different"] {
                fixture
                    .assert_refused(
                        surface,
                        &update(body),
                        "used",
                        Some(NEWCOMER),
                        BODY_CONFLICT,
                    )
                    .await?;
            }
            fixture
                .assert_refused(
                    surface,
                    &drop_table(),
                    "used",
                    Some(NEWCOMER),
                    BODY_CONFLICT,
                )
                .await?;
            if state != ClaimState::Malformed {
                let reply = send(
                    &fixture.router,
                    surface,
                    &update("different"),
                    "used",
                    Some(ADMIN),
                )
                .await?;
                assert_eq!(reply.status, StatusCode::CONFLICT, "{what}");
                assert_eq!(
                    reply.message(),
                    "Idempotency-Key already used with different request body",
                    "{what}"
                );
            }
        }
    }
    Ok(())
}

fn catalog_mutation(request: &ApplyCatalogDdlRequest) -> DomainMutation {
    DomainMutation {
        kind: request.ddl.clone().map(domain_mutation::Kind::Catalog),
    }
}

/// The orchestration participant of a root, which needs no catalog grant.
fn cancel_run(run: &str) -> DomainMutation {
    root_request("", "", "unused", run)
        .mutations
        .pop()
        .expect("orchestration participant")
}

async fn assert_body_conflict(
    fixture: &Fixture,
    mutations: Vec<DomainMutation>,
    key: &str,
    user: &str,
    what: &str,
) -> Result<()> {
    let root = CommitRootTransactionRequest { mutations };
    let reply = post(&fixture.router, ROOT, &root, key, Some(user)).await?;
    assert_eq!(reply.status, StatusCode::CONFLICT, "{what} as {user}");
    assert_eq!(reply.message(), BODY_CONFLICT, "{what} as {user}");
    Ok(())
}

/// The key of a root with a catalog operation tells a caller who may not manage
/// its table nothing about that operation. A catalog request gets the refusal
/// that its own authority calls for. A request without a catalog operation gets
/// the conflict of any used key.
#[tokio::test]
async fn a_catalog_root_key_refuses_every_uncovered_request_alike() -> Result<()> {
    for state in [
        ClaimState::Visible,
        ClaimState::InProgress,
        ClaimState::RepairPending,
        ClaimState::Unrecorded,
        ClaimState::Malformed,
    ] {
        let what = format!("{state:?}");
        let fixture = Fixture::new().await?;
        transaction_runs::seed_runs(&fixture.storage, &["run-root", "run-other"]).await?;
        let matching = vec![catalog_mutation(&update("changed")), cancel_run("run-root")];
        let root = CommitRootTransactionRequest {
            mutations: matching.clone(),
        };
        post(&fixture.router, ROOT, &root, "used", Some(ADMIN))
            .await?
            .assert_ok(&what);
        send(
            &fixture.router,
            Surface::Apply,
            &drop_table(),
            "drop",
            Some(ADMIN),
        )
        .await?
        .assert_ok(&what);
        let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
        seed_newcomer(&fixture.storage, &replacement).await?;
        fixture
            .rewrite_claim(ControlPlaneTxDomain::Root, "used", state)
            .await?;

        let before = store_cut(&fixture.backend).await?;
        for (user, mutations, message) in [
            (NEWCOMER, matching, BODY_CONFLICT),
            (
                NEWCOMER,
                vec![catalog_mutation(&update("changed"))],
                BODY_CONFLICT,
            ),
            (
                NEWCOMER,
                vec![catalog_mutation(&drop_table())],
                BODY_CONFLICT,
            ),
            (
                "stranger",
                vec![catalog_mutation(&update("changed"))],
                "update_table_denied:authz_absence_of_allow",
            ),
        ] {
            let root = CommitRootTransactionRequest { mutations };
            let reply = post(&fixture.router, ROOT, &root, "used", Some(user)).await?;
            assert_eq!(reply.status, refusal_status(message), "{what} as {user}");
            assert_eq!(reply.message(), message, "{what} as {user}");
            assert_eq!(store_cut(&fixture.backend).await?, before, "{what} wrote");
        }
        for (user, run) in [
            (NEWCOMER, "run-root"),
            (NEWCOMER, "run-other"),
            ("stranger", "run-root"),
        ] {
            assert_body_conflict(&fixture, vec![cancel_run(run)], "used", user, &what).await?;
            assert_eq!(store_cut(&fixture.backend).await?, before, "{what} wrote");
        }
        if state != ClaimState::Malformed {
            let other = vec![cancel_run("run-other")];
            assert_body_conflict(&fixture, other, "used", ADMIN, &what).await?;
        }
    }
    Ok(())
}

/// A root without a catalog operation needs no catalog grant to be retried or
/// to report a conflict, also when an earlier version wrote its claim.
#[tokio::test]
async fn a_key_without_a_catalog_operation_keeps_its_replies() -> Result<()> {
    let fixture = Fixture::new().await?;
    transaction_runs::seed_runs(&fixture.storage, &["run-root", "run-other"]).await?;
    seed_newcomer(&fixture.storage, &fixture.table_id).await?;
    let root = CommitRootTransactionRequest {
        mutations: vec![cancel_run("run-root")],
    };
    for recorded in [true, false] {
        let what = format!("recorded={recorded}");
        if !recorded {
            let mut claim = load_idempotency_record(
                fixture.backend.clone(),
                ControlPlaneTxDomain::Root,
                "cancel",
            )
            .await?;
            assert!(claim.catalog_scope.take().is_some());
            let path = ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Root, "cancel");
            fixture.put(&path, serde_json::to_vec(&claim)?).await?;
        }
        for _ in 0..2 {
            post(&fixture.router, ROOT, &root, "cancel", Some("stranger"))
                .await?
                .assert_ok(&what);
        }
        let claim = load_idempotency_record(
            fixture.backend.clone(),
            ControlPlaneTxDomain::Root,
            "cancel",
        )
        .await?;
        lookup(&fixture, Surface::Root, &claim.tx_id, "stranger")
            .await?
            .assert_ok("non-catalog root");
        if recorded {
            let path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Root, &claim.tx_id);
            let original = fixture.storage.get_raw(&path).await?;
            let mut record: ControlPlaneTxRecord<Value> = serde_json::from_slice(&original)?;
            record.status = ControlPlaneTxStatus::Aborted;
            record.result = None;
            record.visible_at = None;
            fixture.put(&path, serde_json::to_vec(&record)?).await?;
            lookup(&fixture, Surface::Root, &claim.tx_id, "stranger")
                .await?
                .assert_ok("aborted non-catalog root");
            fixture.put(&path, original.to_vec()).await?;
        }
        for (user, mutation) in [
            ("stranger", cancel_run("run-other")),
            (NEWCOMER, catalog_mutation(&update("changed"))),
        ] {
            assert_body_conflict(&fixture, vec![mutation], "cancel", user, &what).await?;
        }
    }
    Ok(())
}

/// A caller who may make the change they send gets one answer for a key that was
/// used, whether for an object of their own or for one they may not manage. The
/// location refusal comes first, so it does not depend on the key.
#[tokio::test]
async fn a_permitted_request_does_not_tell_whose_key_it_hit() -> Result<()> {
    for surface in SURFACES {
        let fixture = Fixture::new().await?;
        let own = register_table(&fixture.storage, SCHEMA, "own", USER).await?;
        seed_newcomer(&fixture.storage, &own).await?;
        let change = |table: &str, text: &str, location: Option<&str>| {
            let mut request = catalog_update_table_request("", "", SCHEMA, table, Some(text));
            if let Some(catalog_ddl_operation::Op::UpdateTable(update)) =
                request.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
            {
                update.location = location.map(str::to_string);
            }
            request
        };
        for (key, table, user) in [("foreign", TABLE, ADMIN), ("own", "own", NEWCOMER)] {
            send(
                &fixture.router,
                surface,
                &change(table, "first", None),
                key,
                Some(user),
            )
            .await?
            .assert_ok(key);
        }

        let before = store_cut(&fixture.backend).await?;
        let mut answers = Vec::new();
        for (location, keys) in [
            (None, vec!["foreign", "own"]),
            (Some("data/elsewhere"), vec!["foreign", "own", "unused"]),
        ] {
            let mut alike = Vec::new();
            for key in keys {
                let request = change("own", "second", location);
                let reply = send(&fixture.router, surface, &request, key, Some(NEWCOMER)).await?;
                let mut body: Value = serde_json::from_slice(&reply.body)?;
                let fields = body.as_object_mut().context("error body")?;
                fields.retain(|name, _| !name.to_lowercase().contains("request"));
                alike.push((reply.status, body));
            }
            alike.dedup();
            answers.push(alike);
        }
        let [conflict, location] = answers.as_slice() else {
            anyhow::bail!("two kinds of request");
        };
        assert_eq!(conflict.len(), 1, "{surface:?}: {conflict:?}");
        assert_eq!(location.len(), 1, "{surface:?}: {location:?}");
        let statuses: Vec<_> = answers
            .iter()
            .flatten()
            .map(|(status, _)| *status)
            .collect();
        assert_eq!(statuses, [StatusCode::CONFLICT, StatusCode::BAD_REQUEST]);
        assert_eq!(
            store_cut(&fixture.backend).await?,
            before,
            "{surface:?} wrote"
        );
    }
    Ok(())
}

/// Without a readable permission view a root that changes no table gets one
/// answer for a used key, whatever the key was used for.
#[tokio::test]
async fn an_unreadable_ledger_does_not_tell_what_a_root_key_was_used_for() -> Result<()> {
    let fixture = Fixture::new().await?;
    transaction_runs::seed_runs(&fixture.storage, &["run-root", "run-other"]).await?;
    send(
        &fixture.router,
        Surface::Root,
        &update("changed"),
        "catalog",
        Some(ADMIN),
    )
    .await?
    .assert_ok("catalog root");
    let root = CommitRootTransactionRequest {
        mutations: vec![cancel_run("run-root")],
    };
    post(&fixture.router, ROOT, &root, "cancel", Some("stranger"))
        .await?
        .assert_ok("orchestration root");
    support::catalog_grants::damage_watermarks(&fixture.backend).await?;
    let before = store_cut(&fixture.backend).await?;
    for user in ["stranger", ADMIN] {
        for key in ["cancel", "catalog"] {
            let other = vec![cancel_run("run-other")];
            assert_body_conflict(&fixture, other, key, user, key).await?;
        }
    }
    assert_eq!(store_cut(&fixture.backend).await?, before);
    Ok(())
}

/// While the catalog cannot be read, a retry of a create is still answered, on the
/// IDs that its claim recorded. Everyone else gets the read error of an unused key.
#[tokio::test]
async fn a_create_can_be_retried_while_the_catalog_is_unreadable() -> Result<()> {
    const TWIN: &str = "twin";
    for surface in SURFACES {
        let fixture = Fixture::new().await?;
        publish_marker(&fixture.storage).await?;
        seed_principal(&fixture.storage, TWIN).await?;
        let schema = format!("default.{SCHEMA}");
        for (user, privilege, object) in [
            (USER, "CREATE_TABLE", ("SCHEMA", schema.as_str())),
            (TWIN, "CREATE_TABLE", ("SCHEMA", schema.as_str())),
            (TWIN, "USE_SCHEMA", ("SCHEMA", schema.as_str())),
            (TWIN, "USE_CATALOG", ("CATALOG", "default")),
        ] {
            grant(&fixture.storage, user, privilege, object).await?;
        }
        let register_at = |name: &str| {
            let mut request = catalog_request("", "", name);
            if let Some(catalog_ddl_operation::Op::RegisterTable(register)) =
                request.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
            {
                register.location = Some(format!("data/{name}"));
            }
            request
        };
        let create = register_at("created");
        let first = send(&fixture.router, surface, &create, "created", Some(USER)).await?;
        first.assert_ok("create");
        // An empty projection governs no location. A committed registration records
        // none any more, so its retry does not depend on that.
        publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
            .await?;

        let pointer = CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog);
        *fixture.faults.unreadable.lock().expect("unreadable") = Some(pointer);
        let retry = send(&fixture.router, surface, &create, "created", Some(USER)).await?;
        retry.assert_ok("retry");
        assert_eq!(retry.body, first.body, "{surface:?}");

        let before = store_cut(&fixture.backend).await?;
        let other = register_at("other");
        for (request, user) in [(&create, TWIN), (&create, "stranger"), (&other, USER)] {
            let what = format!("{surface:?} {user}");
            let used = send(&fixture.router, surface, request, "created", Some(user)).await?;
            let unused = send(&fixture.router, surface, request, "unused", Some(user)).await?;
            assert_eq!(used.status, StatusCode::SERVICE_UNAVAILABLE, "{what}");
            assert_eq!(used.status, unused.status, "{what}");
            assert_eq!(used.message(), unused.message(), "{what}");
        }
        assert_eq!(
            store_cut(&fixture.backend).await?,
            before,
            "{surface:?} wrote"
        );
        // The claim does not replace the privilege.
        revoke(
            &fixture.storage,
            USER,
            "CREATE_TABLE",
            ("SCHEMA", schema.as_str()),
        )
        .await?;
        let revoked = send(&fixture.router, surface, &create, "created", Some(USER)).await?;
        assert!(!revoked.status.is_success(), "{surface:?} revoked");
    }
    Ok(())
}

/// A location that lost its governance does not turn a failed read of the
/// committed attempt into a refused location. Only a caller who may register
/// the table is told.
#[tokio::test]
async fn a_committed_registration_reports_a_failed_read() -> Result<()> {
    for surface in SURFACES {
        let fixture = Fixture::new().await?;
        let register_at = |name: &str| {
            let mut request = catalog_request("", "", name);
            if let Some(catalog_ddl_operation::Op::RegisterTable(register)) =
                request.ddl.as_mut().and_then(|ddl| ddl.op.as_mut())
            {
                register.location = Some(format!("data/{name}"));
            }
            request
        };
        let created = register_at("created");
        let first = send(&fixture.router, surface, &created, "created", Some(ADMIN)).await?;
        first.assert_ok("registration");
        // An empty projection governs no location.
        publish_current_metastore_projection(&fixture.storage, &ProjectionRegistry::default())
            .await?;
        let retry = send(&fixture.router, surface, &created, "created", Some(ADMIN)).await?;
        retry.assert_ok("retry");
        assert_eq!(retry.body, first.body);

        let claim = ControlPlaneTxPaths::idempotency(
            ControlPlaneTxDomain::Catalog,
            &catalog_key(surface, "created"),
        );
        *fixture.faults.unreadable.lock().expect("unreadable") = Some(claim);
        let before = store_cut(&fixture.backend).await?;
        for (request, key, user, status) in [
            (
                &created,
                "created",
                ADMIN,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (&created, "created", "stranger", StatusCode::FORBIDDEN),
            (&created, "unused", ADMIN, StatusCode::BAD_REQUEST),
            (
                &register_at("other"),
                "unused",
                ADMIN,
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let reply = send(&fixture.router, surface, request, key, Some(user)).await?;
            assert_eq!(reply.status, status, "{surface:?} {key} as {user}");
        }
        assert_eq!(store_cut(&fixture.backend).await?, before);
    }
    Ok(())
}

/// The key of a registration is covered by `CREATE_TABLE` on its schema, not by
/// what the caller may do with the operation they send.
#[tokio::test]
async fn a_registration_key_needs_the_registration_grant() -> Result<()> {
    for surface in SURFACES {
        let what = format!("{surface:?}");
        let fixture = Fixture::new().await?;
        seed_newcomer(&fixture.storage, &fixture.table_id).await?;
        let register = catalog_request("", "", "created");
        send(&fixture.router, surface, &register, "used", Some(ADMIN))
            .await?
            .assert_ok(&what);
        fixture
            .assert_refused(
                surface,
                &update("changed"),
                "used",
                Some(NEWCOMER),
                BODY_CONFLICT,
            )
            .await?;
        let schema = format!("default.{SCHEMA}");
        grant(
            &fixture.storage,
            NEWCOMER,
            "CREATE_TABLE",
            ("SCHEMA", &schema),
        )
        .await?;
        let reply = send(
            &fixture.router,
            surface,
            &update("changed"),
            "used",
            Some(NEWCOMER),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::CONFLICT, "{what}");
        assert_eq!(reply.message(), BODY_CONFLICT, "{what}");
    }
    Ok(())
}

/// `MANAGE` on a claim's table covers the claim only with usage on that table's
/// own schema. Naming a schema the caller may use does not stand in for it.
#[tokio::test]
async fn a_claim_is_covered_on_its_own_schema() -> Result<()> {
    const OTHER: &str = "other";
    for surface in SURFACES {
        for recorded in [true, false] {
            let what = format!("{surface:?} recorded={recorded}");
            let fixture = Fixture::new().await?;
            let storage = &fixture.storage;
            seed_schema(storage, OTHER).await?;
            seed_securable(storage, "SCHEMA", "default.other").await?;
            let elsewhere = register_table(storage, OTHER, TABLE, USER).await?;
            seed_principal(storage, NEWCOMER).await?;
            for (privilege, object) in [
                ("USE_CATALOG", ("CATALOG", "default")),
                ("USE_SCHEMA", ("SCHEMA", "default.other")),
                ("MANAGE", ("TABLE", elsewhere.as_str())),
                ("MANAGE", ("TABLE", fixture.table_id.as_str())),
            ] {
                grant(storage, NEWCOMER, privilege, object).await?;
            }
            send(
                &fixture.router,
                surface,
                &update("changed"),
                "used",
                Some(ADMIN),
            )
            .await?
            .assert_ok(&what);
            if !recorded {
                let mut keys = vec![(ControlPlaneTxDomain::Catalog, catalog_key(surface, "used"))];
                if surface == Surface::Root {
                    keys.push((ControlPlaneTxDomain::Root, "used".to_string()));
                }
                for (domain, key) in keys {
                    let mut claim =
                        load_idempotency_record(fixture.backend.clone(), domain, &key).await?;
                    claim.catalog_scope = None;
                    let path = ControlPlaneTxPaths::idempotency(domain, &key);
                    fixture.put(&path, serde_json::to_vec(&claim)?).await?;
                }
            }

            let mismatch =
                catalog_update_table_request("", "", OTHER, TABLE, Some("another table"));
            fixture
                .assert_refused(surface, &mismatch, "used", Some(NEWCOMER), BODY_CONFLICT)
                .await?;
            for key in ["used", "unused"] {
                let message = "update_table_denied:authz_absence_of_allow";
                fixture
                    .assert_refused(surface, &update("changed"), key, Some(NEWCOMER), message)
                    .await?;
            }

            let schema = format!("default.{SCHEMA}");
            grant(storage, NEWCOMER, "USE_SCHEMA", ("SCHEMA", &schema)).await?;
            send(
                &fixture.router,
                surface,
                &update("changed"),
                "used",
                Some(NEWCOMER),
            )
            .await?
            .assert_ok(&what);
            if recorded {
                let reply = send(&fixture.router, surface, &mismatch, "used", Some(NEWCOMER));
                let reply = reply.await?;
                assert_eq!(reply.status, StatusCode::CONFLICT, "{what}");
                assert_eq!(reply.message(), BODY_CONFLICT, "{what}");
            } else {
                // Nothing says which schema this claim is in, so telling another
                // request about it takes a metastore administrator.
                fixture
                    .assert_refused(surface, &mismatch, "used", Some(NEWCOMER), BODY_CONFLICT)
                    .await?;
            }
        }
    }
    Ok(())
}

/// A root claims its key before its catalog participant does. Its transaction
/// ID is not returned to a caller who may not manage the table it is for.
#[tokio::test]
async fn a_root_claim_without_a_catalog_claim_discloses_no_state() -> Result<()> {
    let fixture = Fixture::new().await?;
    send(
        &fixture.router,
        Surface::Root,
        &drop_table(),
        "drop",
        Some(ADMIN),
    )
    .await?
    .assert_ok("root drop");
    let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
    seed_newcomer(&fixture.storage, &replacement).await?;
    fixture
        .storage
        .delete(&ControlPlaneTxPaths::idempotency(
            ControlPlaneTxDomain::Catalog,
            &catalog_key(Surface::Root, "drop"),
        ))
        .await?;

    for state in [ClaimState::InProgress, ClaimState::Unrecorded] {
        let tx_id = fixture
            .rewrite_claim(ControlPlaneTxDomain::Root, "drop", state)
            .await?;
        fixture
            .assert_refused(
                Surface::Root,
                &drop_table(),
                "drop",
                Some(NEWCOMER),
                BODY_CONFLICT,
            )
            .await?;
        let reply = send(
            &fixture.router,
            Surface::Root,
            &drop_table(),
            "drop",
            Some(ADMIN),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::CONFLICT, "{state:?}");
        assert!(reply.message().contains(&tx_id), "{state:?}");
    }
    Ok(())
}

const SCHEMA_MANAGER: &str = "schema-manager";

/// The refusal of a drop whose name is gone and whose key was used. The schema's
/// manager may drop what the name resolves to, so the key is what refuses them.
/// Anyone else gets the refusal of an unused key.
fn drop_refusal(user: &str) -> &'static str {
    if user == SCHEMA_MANAGER {
        BODY_CONFLICT
    } else {
        "drop_table_denied:authz_absence_of_allow"
    }
}

/// What is left of a completed drop whose claims do not record its table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Evidence {
    Intact,
    EventMissing,
    EventMalformed,
    EventReadFails,
    /// Roots only. The root's receipt still names the child.
    ChildClaimMissing,
    ChildMissing,
}

impl Evidence {
    const DIRECT: [Self; 4] = [
        Self::Intact,
        Self::EventMissing,
        Self::EventMalformed,
        Self::EventReadFails,
    ];
    const ROOT: [Self; 6] = [
        Self::Intact,
        Self::EventMissing,
        Self::EventMalformed,
        Self::EventReadFails,
        Self::ChildClaimMissing,
        Self::ChildMissing,
    ];

    const fn names_the_table(self) -> bool {
        matches!(self, Self::Intact | Self::ChildClaimMissing)
    }
}

impl Fixture {
    /// A fixture where [`USER`] may manage the table and [`SCHEMA_MANAGER`]
    /// only its schema.
    async fn with_managers() -> Result<Self> {
        let fixture = Self::new().await?;
        let storage = &fixture.storage;
        let schema = format!("default.{SCHEMA}");
        grant(storage, USER, "MANAGE", ("TABLE", &fixture.table_id)).await?;
        seed_principal(storage, SCHEMA_MANAGER).await?;
        for (privilege, object) in [
            ("USE_CATALOG", ("CATALOG", "default")),
            ("USE_SCHEMA", ("SCHEMA", schema.as_str())),
            ("MANAGE", ("SCHEMA", schema.as_str())),
        ] {
            grant(storage, SCHEMA_MANAGER, privilege, object).await?;
        }
        Ok(fixture)
    }

    /// Removes the recorded scopes of a completed drop, as an earlier version
    /// would have left its claims, and damages its evidence.
    async fn damage(&self, surface: Surface, key: &str, evidence: Evidence) -> Result<()> {
        let child_key = catalog_key(surface, key);
        let mut claims = vec![(ControlPlaneTxDomain::Catalog, child_key.as_str())];
        if surface == Surface::Root {
            claims.push((ControlPlaneTxDomain::Root, key));
        }
        let mut child = None;
        for (domain, key) in claims {
            let mut claim = load_idempotency_record(self.backend.clone(), domain, key).await?;
            assert!(claim.catalog_scope.take().is_some());
            assert!(claim.visible_at.is_some());
            let path = ControlPlaneTxPaths::idempotency(domain, key);
            self.put(&path, serde_json::to_vec(&claim)?).await?;
            child.get_or_insert((path, claim.tx_id));
        }
        let (child_path, child_tx) = child.context("catalog claim")?;
        let record_path = ControlPlaneTxPaths::record(ControlPlaneTxDomain::Catalog, &child_tx);
        let record: ControlPlaneTxRecord<Value> =
            serde_json::from_slice(&self.storage.get_raw(&record_path).await?)?;
        let receipt = record.result.context("catalog receipt")?;
        let event_id = receipt
            .get("eventId")
            .and_then(Value::as_str)
            .context("event ID")?;
        let event_path = CatalogPaths::ledger_event(CatalogDomain::Catalog, event_id);
        self.storage.get_raw(&event_path).await?;
        match evidence {
            Evidence::Intact => {}
            Evidence::EventMissing => self.storage.delete(&event_path).await?,
            Evidence::EventMalformed => self.put(&event_path, b"not json".to_vec()).await?,
            Evidence::EventReadFails => {
                *self.faults.unreadable.lock().expect("unreadable") = Some(event_path);
            }
            Evidence::ChildClaimMissing => self.storage.delete(&child_path).await?,
            Evidence::ChildMissing => {
                self.storage.delete(&child_path).await?;
                self.storage.delete(&record_path).await?;
            }
        }
        Ok(())
    }

    async fn delete_claims(&self, surface: Surface, key: &str) -> Result<()> {
        let child = ControlPlaneTxPaths::idempotency(
            ControlPlaneTxDomain::Catalog,
            &catalog_key(surface, key),
        );
        self.storage.delete(&child).await?;
        if surface == Surface::Root {
            let root = ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Root, key);
            self.storage.delete(&root).await?;
        }
        Ok(())
    }

    /// Puts an applied request back to before its claims became visible, as a
    /// version that recorded no scope could leave it. Returns the transaction ID
    /// that its key names.
    async fn unfinish(
        &self,
        surface: Surface,
        key: &str,
        left: Unfinished,
        stale: bool,
    ) -> Result<String> {
        let mut claims = vec![(ControlPlaneTxDomain::Catalog, catalog_key(surface, key))];
        if surface == Surface::Root {
            claims.push((ControlPlaneTxDomain::Root, key.to_string()));
        }
        let mut named = None;
        for (domain, key) in claims {
            let tx_id = self
                .rewrite_claim(domain, &key, ClaimState::Unrecorded)
                .await?;
            let claim_path = ControlPlaneTxPaths::idempotency(domain, &key);
            let record_path = ControlPlaneTxPaths::record(domain, &tx_id);
            for (path, field) in [(&claim_path, "createdAt"), (&record_path, "preparedAt")] {
                let mut value: Value = serde_json::from_slice(&self.storage.get_raw(path).await?)?;
                let fields = value.as_object_mut().context("object")?;
                if stale {
                    fields.insert(field.to_string(), Value::from("2020-01-01T00:00:00Z"));
                }
                if left == Unfinished::Appended && path == &record_path {
                    fields.insert("repairPending".to_string(), Value::Bool(true));
                }
                self.put(path, serde_json::to_vec(&value)?).await?;
            }
            // Only the catalog record is lost. A root keeps its own.
            if left == Unfinished::RecordMissing && domain == ControlPlaneTxDomain::Catalog {
                self.storage.delete(&record_path).await?;
            }
            named = Some(tx_id);
        }
        named.context("claim")
    }

    /// Takes out of `after` what a root adds to `before` when its participant is
    /// refused: its claim, its aborted record, and its use of the root lock.
    async fn take_aborted_root(
        &self,
        key: &str,
        before: &mut BTreeMap<String, Bytes>,
        after: &mut BTreeMap<String, Bytes>,
    ) -> Result<()> {
        let scoped = |path: &str| {
            format!(
                "tenant={}/workspace={}/{path}",
                support::TENANT,
                support::WORKSPACE
            )
        };
        let domain = ControlPlaneTxDomain::Root;
        let claim = load_idempotency_record(self.backend.clone(), domain, key).await?;
        let claim_path = scoped(&ControlPlaneTxPaths::idempotency(domain, key));
        assert!(after.remove(&claim_path).is_some());
        let record_path = scoped(&ControlPlaneTxPaths::record(domain, &claim.tx_id));
        let record = after.remove(&record_path).context("root record")?;
        let record: ControlPlaneTxRecord<Value> = serde_json::from_slice(&record)?;
        assert_eq!(record.status, ControlPlaneTxStatus::Aborted);
        assert!(record.result.is_none());
        assert!(!before.contains_key(&claim_path) && !before.contains_key(&record_path));
        let lock = scoped(&ControlPlaneTxPaths::root_lock());
        assert_ne!(before.remove(&lock), after.remove(&lock));
        Ok(())
    }

    /// How a reply to a used drop key differs from the refusal of `user`, or what
    /// it wrote. `kept` is the store the refusal must leave.
    async fn not_refused(
        &self,
        user: &str,
        reply: &Reply,
        kept: &BTreeMap<String, Bytes>,
    ) -> Result<Option<String>> {
        let refusal = drop_refusal(user);
        if reply.status != refusal_status(refusal) || reply.message() != refusal {
            return Ok(Some(format!("{} {}", reply.status, reply.message())));
        }
        let changed = store_cut(&self.backend).await? != *kept;
        Ok(changed.then(|| "refused after a write".to_string()))
    }
}

/// A completed drop always has an event. When a claim without a recorded scope
/// has lost it, or its table cannot be told, `MANAGE` on the schema does not
/// stand in for `MANAGE` on the table: only a metastore administrator is told
/// the outcome.
#[tokio::test]
async fn unresolvable_evidence_is_not_an_attempt_without_a_table() -> Result<()> {
    let mut wrong = Vec::new();
    for surface in SURFACES {
        let evidence: &[Evidence] = match surface {
            Surface::Apply => &Evidence::DIRECT,
            Surface::Root => &Evidence::ROOT,
        };
        for &evidence in evidence {
            let what = format!("{surface:?} {evidence:?}");
            let fixture = Fixture::with_managers().await?;
            let first = send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN)).await?;
            first.assert_ok(&what);
            fixture.damage(surface, "drop", evidence).await?;

            let before = store_cut(&fixture.backend).await?;
            for user in [SCHEMA_MANAGER, USER] {
                let reply =
                    send(&fixture.router, surface, &drop_table(), "drop", Some(user)).await?;
                if user == USER && evidence.names_the_table() {
                    if reply.status != StatusCode::OK || reply.body != first.body {
                        wrong.push(format!("{what} as {user}: {}", reply.message()));
                    }
                } else if user == SCHEMA_MANAGER && evidence == Evidence::EventReadFails {
                    // A failed read says nothing about the key. It is no conflict.
                    if reply.status != StatusCode::INTERNAL_SERVER_ERROR
                        || store_cut(&fixture.backend).await? != before
                    {
                        wrong.push(format!(
                            "{what} as {user}: {} {}",
                            reply.status,
                            reply.message()
                        ));
                    }
                } else if let Some(problem) = fixture.not_refused(user, &reply, &before).await? {
                    wrong.push(format!("{what} as {user}: {problem}"));
                }
            }
            let reply = send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN)).await?;
            reply.assert_ok(&what);
            assert_eq!(reply.body, first.body, "{what}");
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// What a claim that never became visible leaves of its attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unfinished {
    NoEvent,
    /// An append may have happened, but its event is not recorded.
    Appended,
    RecordMissing,
}

/// A claim without a recorded scope that names no table needs an administrator,
/// also when its attempt may have changed nothing: a drop that published and
/// then lost its record looks the same. Nobody else learns of the claim or
/// replaces it, before or after the stale timeout.
#[tokio::test]
async fn an_unrecorded_attempt_that_names_no_table_needs_an_administrator() -> Result<()> {
    let mut disclosed = Vec::new();
    for surface in SURFACES {
        for (left, stale) in [
            (Unfinished::NoEvent, false),
            (Unfinished::NoEvent, true),
            (Unfinished::Appended, false),
            (Unfinished::RecordMissing, false),
            (Unfinished::RecordMissing, true),
        ] {
            let what = format!("{surface:?} {left:?} stale={stale}");
            let fixture = Fixture::with_managers().await?;
            send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN))
                .await?
                .assert_ok(&what);
            let tx_id = fixture.unfinish(surface, "drop", left, stale).await?;

            let before = store_cut(&fixture.backend).await?;
            for user in [SCHEMA_MANAGER, USER] {
                let reply =
                    send(&fixture.router, surface, &drop_table(), "drop", Some(user)).await?;
                if let Some(problem) = fixture.not_refused(user, &reply, &before).await? {
                    disclosed.push(format!("{what} as {user}: {problem}"));
                }
            }
            if stale {
                // The administrator takes the key over, for a table that exists.
                register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
            }
            let reply = send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN)).await?;
            if stale {
                reply.assert_ok(&what);
                assert!(fixture.table(TABLE).await?.is_none(), "{what}");
            } else {
                assert_eq!(reply.status, StatusCode::CONFLICT, "{what}");
                assert!(reply.message().contains(&tx_id), "{what}");
            }
        }
    }
    assert!(disclosed.is_empty(), "{disclosed:#?}");
    Ok(())
}

/// A registration names no existing table. Its claim is identified by the hash
/// of its own request, so `CREATE_TABLE` covers a retry of that registration
/// and nothing else: neither an update nor a drop on the key, nor a
/// registration sent on the key of a drop.
#[tokio::test]
async fn an_unrecorded_registration_is_covered_only_for_its_own_request() -> Result<()> {
    for surface in SURFACES {
        let what = format!("{surface:?}");
        let fixture = Fixture::with_managers().await?;
        let schema = format!("default.{SCHEMA}");
        grant(&fixture.storage, USER, "CREATE_TABLE", ("SCHEMA", &schema)).await?;
        let register = catalog_request("", "", "created");
        let first = send(&fixture.router, surface, &register, "register", Some(ADMIN)).await?;
        first.assert_ok(&what);
        fixture
            .damage(surface, "register", Evidence::Intact)
            .await?;
        let retry = send(&fixture.router, surface, &register, "register", Some(USER)).await?;
        retry.assert_ok(&what);
        assert_eq!(retry.body, first.body, "{what}");
        for request in [update("changed"), drop_table()] {
            fixture
                .assert_refused(surface, &request, "register", Some(USER), BODY_CONFLICT)
                .await?;
        }

        send(&fixture.router, surface, &drop_table(), "drop", Some(ADMIN))
            .await?
            .assert_ok(&what);
        fixture
            .unfinish(surface, "drop", Unfinished::RecordMissing, true)
            .await?;
        // The table that the drop removed, and another one.
        for table in [TABLE, "another"] {
            let register = catalog_request("", "", table);
            fixture
                .assert_refused(surface, &register, "drop", Some(USER), BODY_CONFLICT)
                .await?;
        }
    }
    Ok(())
}

/// A root that published its super-manifest and stopped before it was finalized
/// has no receipt. Without its child's claim nothing shows whether the child
/// changed a table, so a claim that records no scope needs an administrator. A
/// recorded scope does not depend on the child.
#[tokio::test]
async fn an_unfinished_root_without_its_child_claim_needs_an_administrator() -> Result<()> {
    let fixture = Fixture::with_managers().await?;
    let root = Surface::Root;
    send(&fixture.router, root, &drop_table(), "drop", Some(ADMIN))
        .await?
        .assert_ok("root drop");
    let child =
        ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Catalog, &catalog_key(root, "drop"));
    fixture.storage.delete(&child).await?;

    for (state, covered) in [
        (ClaimState::InProgress, vec![USER, ADMIN]),
        (ClaimState::Unrecorded, vec![ADMIN]),
    ] {
        let tx_id = fixture
            .rewrite_claim(ControlPlaneTxDomain::Root, "drop", state)
            .await?;
        let manifest = ControlPlaneTxPaths::root_super_manifest(&tx_id);
        fixture.storage.get_raw(&manifest).await?;
        for user in [SCHEMA_MANAGER, USER, ADMIN] {
            let what = format!("{state:?} as {user}");
            if covered.contains(&user) {
                let reply = send(&fixture.router, root, &drop_table(), "drop", Some(user)).await?;
                assert_eq!(reply.status, StatusCode::CONFLICT, "{what}");
                assert!(reply.message().contains(&tx_id), "{what}");
            } else {
                let message = drop_refusal(user);
                fixture
                    .assert_refused(root, &drop_table(), "drop", Some(user), message)
                    .await?;
            }
        }
    }
    Ok(())
}

/// A claim that another request writes between the authorization and the claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LateClaim {
    Malformed,
    /// Its transaction record cannot be decoded.
    MalformedRecord,
    /// Old enough to be fenced and replaced.
    Stale,
    /// Completed, from a version that did not record its table.
    Unrecorded,
}

/// A claim on the table dropped before appears after a manager of only its
/// replacement was authorized. It is refused before it is decoded, fenced,
/// replaced or returned: for a direct request, a root's own key, and the key of
/// its catalog participant.
#[tokio::test]
async fn a_late_claim_is_covered_before_it_is_decoded_or_fenced() -> Result<()> {
    let mut disclosed = Vec::new();
    for state in [
        LateClaim::Malformed,
        LateClaim::MalformedRecord,
        LateClaim::Stale,
        LateClaim::Unrecorded,
    ] {
        for (surface, domain) in [
            (Surface::Apply, ControlPlaneTxDomain::Catalog),
            (Surface::Root, ControlPlaneTxDomain::Root),
            (Surface::Root, ControlPlaneTxDomain::Catalog),
        ] {
            let what = format!("{state:?} {surface:?} {domain:?}");
            let fixture = Fixture::new().await?;
            send(&fixture.router, surface, &drop_table(), "late", Some(ADMIN))
                .await?
                .assert_ok(&what);
            let key = if domain == ControlPlaneTxDomain::Root {
                "late".to_string()
            } else {
                catalog_key(surface, "late")
            };
            let rewritten = match state {
                LateClaim::Malformed => ClaimState::Malformed,
                LateClaim::Unrecorded => ClaimState::Visible,
                LateClaim::MalformedRecord | LateClaim::Stale => ClaimState::InProgress,
            };
            let tx_id = fixture.rewrite_claim(domain, &key, rewritten).await?;
            let claim_path = ControlPlaneTxPaths::idempotency(domain, &key);
            let record_path = ControlPlaneTxPaths::record(domain, &tx_id);
            let mut claim = fixture.storage.get_raw(&claim_path).await?;
            if state != LateClaim::Malformed {
                let mut value: Value = serde_json::from_slice(&claim)?;
                let fields = value.as_object_mut().context("claim")?;
                match state {
                    LateClaim::Unrecorded => {
                        assert!(fields.remove("catalogScope").is_some());
                    }
                    LateClaim::Stale => {
                        let long_ago = Value::from("2020-01-01T00:00:00Z");
                        fields.insert("createdAt".to_string(), long_ago.clone());
                        let mut record: Value =
                            serde_json::from_slice(&fixture.storage.get_raw(&record_path).await?)?;
                        record["preparedAt"] = long_ago;
                        fixture
                            .put(&record_path, serde_json::to_vec(&record)?)
                            .await?;
                    }
                    _ => {
                        let malformed = b"{\"status\": 7}".to_vec();
                        fixture.put(&record_path, malformed).await?;
                    }
                }
                claim = Bytes::from(serde_json::to_vec(&value)?);
            }
            fixture.delete_claims(surface, "late").await?;
            let replacement = register_table(&fixture.storage, SCHEMA, TABLE, USER).await?;
            seed_newcomer(&fixture.storage, &replacement).await?;

            // The store as it is once the late claim is written.
            fixture.put(&claim_path, claim.to_vec()).await?;
            let mut kept = store_cut(&fixture.backend).await?;
            fixture.storage.delete(&claim_path).await?;
            *fixture.faults.late.lock().expect("late") = Some((claim_path, claim));

            let reply = send(
                &fixture.router,
                surface,
                &drop_table(),
                "late",
                Some(NEWCOMER),
            )
            .await?;
            assert!(
                fixture.faults.late.lock().expect("late").is_none(),
                "{what}: the claim did not appear"
            );
            let mut after = store_cut(&fixture.backend).await?;
            let refused = reply.status == StatusCode::CONFLICT && reply.message() == BODY_CONFLICT;
            if refused && surface == Surface::Root && domain == ControlPlaneTxDomain::Catalog {
                fixture
                    .take_aborted_root("late", &mut kept, &mut after)
                    .await?;
            }
            let changed: Vec<_> = kept
                .keys()
                .chain(after.keys())
                .filter(|path| kept.get(*path) != after.get(*path))
                .collect();
            if !refused {
                disclosed.push(format!("{what}: {} {}", reply.status, reply.message()));
            } else if !changed.is_empty() {
                disclosed.push(format!("{what}: changed {changed:?}"));
            }
        }
    }
    assert!(disclosed.is_empty(), "{disclosed:#?}");
    Ok(())
}

/// An administrator is refused too when the permission view cannot be read.
#[tokio::test]
async fn an_unreadable_permission_ledger_refuses_every_table_operation() -> Result<()> {
    let fixture = Fixture::new().await?;
    let mut lookups = Vec::new();
    for (surface, domain) in [
        (Surface::Apply, ControlPlaneTxDomain::Catalog),
        (Surface::Root, ControlPlaneTxDomain::Root),
    ] {
        send(
            &fixture.router,
            surface,
            &update("updated"),
            "status",
            Some(ADMIN),
        )
        .await?
        .assert_ok("seed");
        let claim = load_idempotency_record(fixture.backend.clone(), domain, "status").await?;
        lookups.push((surface, claim.tx_id));
    }
    support::catalog_grants::damage_watermarks(&fixture.backend).await?;
    for (surface, id) in lookups {
        let anonymous = lookup(&fixture, surface, &id, None).await?;
        assert_eq!(anonymous.status, StatusCode::NOT_FOUND);
        assert_eq!(
            anonymous,
            lookup(&fixture, surface, &ulid::Ulid::new().to_string(), None).await?
        );
        let unavailable = lookup(&fixture, surface, &id, ADMIN).await?;
        assert_eq!(unavailable.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unavailable.headers["retry-after"], "5");
        assert_eq!(
            unavailable,
            lookup(&fixture, surface, &ulid::Ulid::new().to_string(), ADMIN).await?
        );
    }
    for surface in SURFACES {
        for case in cases(&fixture.table_id) {
            fixture
                .assert_refused(
                    surface,
                    &case.request,
                    case.prefix,
                    Some(ADMIN),
                    &format!("{}:permissions_unavailable", case.prefix),
                )
                .await?;
        }
    }
    Ok(())
}

/// The table is dropped and registered again after authorization read it and
/// before the operation commits.
#[cfg(feature = "test-utils")]
mod replaced_during_the_request {
    use arco_api::config::Config;
    use arco_api::server::Server;

    use super::support::catalog_grants::ReplacingPermissions;
    use super::support::load_catalog_tx_record;
    use super::*;

    #[tokio::test]
    async fn no_operation_applies_the_authorization_to_the_replacement() -> Result<()> {
        for surface in SURFACES {
            for (key, request) in [("update", update("changed")), ("drop", drop_table())] {
                let what = format!("{surface:?} {key}");
                let fixture = Fixture::new().await?;
                let source = Arc::new(ReplacingPermissions::new(
                    fixture.backend.clone(),
                    fixture.storage.clone(),
                    SCHEMA,
                    TABLE,
                ));
                let config = Config {
                    debug: true,
                    ..Config::default()
                };
                let router = Server::with_storage_backend(config, fixture.backend.clone())
                    .test_router_with_catalog_permissions(source.clone());

                let reply = send(&router, surface, &request, key, Some(ADMIN)).await?;
                assert_eq!(reply.status, StatusCode::PRECONDITION_FAILED, "{what}");
                assert_eq!(
                    reply.message(),
                    "table identity changed after authorization",
                    "{what}"
                );
                let replacement = source.replacement().context("the table was replaced")?;
                assert_ne!(replacement, fixture.table_id);
                let table = fixture.table(TABLE).await?.context("replacement")?;
                assert_eq!(table.id, replacement, "{what}");
                assert_eq!(table.description, None, "{what}");

                // The attempt recorded no event, so nothing can apply it later.
                let claim_key = catalog_key(surface, key);
                let claim = load_idempotency_record(
                    fixture.backend.clone(),
                    ControlPlaneTxDomain::Catalog,
                    &claim_key,
                )
                .await?;
                let record = load_catalog_tx_record(fixture.backend.clone(), &claim.tx_id).await?;
                assert_eq!(record.status, ControlPlaneTxStatus::Aborted, "{what}");
                assert!(record.durable_append.is_none(), "{what}");
            }
        }
        Ok(())
    }
}

async fn lookup<'a>(
    f: &Fixture,
    surface: Surface,
    id: &str,
    user: impl Into<Option<&'a str>>,
) -> Result<Reply> {
    use arco_proto::arco::controlplane::v1::{
        GetCatalogTransactionRequest, GetRootTransactionRequest,
    };
    let tx_id = id.to_owned();
    match surface {
        Surface::Apply => {
            post(
                &f.router,
                "/api/v1/transactions/getCatalogTransaction",
                &GetCatalogTransactionRequest { tx_id },
                "lookup",
                user.into(),
            )
            .await
        }
        Surface::Root => {
            post(
                &f.router,
                "/api/v1/transactions/getRootTransaction",
                &GetRootTransactionRequest { tx_id },
                "lookup",
                user.into(),
            )
            .await
        }
    }
}

#[tokio::test]
async fn disclosure_lookup_requires_the_current_grant_and_matching_claim() -> Result<()> {
    for (surface, domain) in [
        (Surface::Apply, ControlPlaneTxDomain::Catalog),
        (Surface::Root, ControlPlaneTxDomain::Root),
    ] {
        let f = Fixture::new().await?;
        let object = ("TABLE", f.table_id.as_str());
        grant(&f.storage, USER, "MANAGE", object).await?;
        send(&f.router, surface, &drop_table(), "lookup", Some(USER))
            .await?
            .assert_ok("drop");
        let mut claim = load_idempotency_record(f.backend.clone(), domain, "lookup").await?;
        let id = claim.tx_id.clone();
        let path = ControlPlaneTxPaths::idempotency(domain, "lookup");
        let missing = lookup(&f, surface, &ulid::Ulid::new().to_string(), USER).await?;
        assert_eq!(missing.status, StatusCode::NOT_FOUND);
        lookup(&f, surface, &id, USER)
            .await?
            .assert_ok("recorded table");
        revoke(&f.storage, USER, "MANAGE", object).await?;
        for user in [USER, "stranger"] {
            assert_eq!(lookup(&f, surface, &id, user).await?, missing);
        }
        grant_again(&f.storage, USER, "MANAGE", object, "restore").await?;
        claim.catalog_scope = None;
        f.put(&path, serde_json::to_vec(&claim)?).await?;
        assert_eq!(lookup(&f, surface, &id, USER).await?, missing);
        lookup(&f, surface, &id, ADMIN)
            .await?
            .assert_ok("legacy admin");
        claim.tx_id = ulid::Ulid::new().to_string();
        f.put(&path, serde_json::to_vec(&claim)?).await?;
        lookup(&f, surface, &id, ADMIN)
            .await?
            .assert_ok("unmatched admin");
        assert_eq!(lookup(&f, surface, &id, USER).await?, missing);
        f.storage.delete(&path).await?;
        lookup(&f, surface, &id, ADMIN)
            .await?
            .assert_ok("unmatched admin");
        assert_eq!(lookup(&f, surface, &id, USER).await?, missing);
    }
    Ok(())
}

#[tokio::test]
async fn disclosure_absent_and_existing_table_refusals_match() -> Result<()> {
    let f = Fixture::new().await?;
    for surface in SURFACES {
        for (existing, absent) in [
            (
                update("changed"),
                catalog_update_table_request("", "", SCHEMA, "absent", Some("changed")),
            ),
            (
                drop_table(),
                catalog_drop_table_request("", "", SCHEMA, "absent"),
            ),
        ] {
            let refused = send(&f.router, surface, &existing, "compare", Some(USER)).await?;
            assert_eq!(refused.status, StatusCode::FORBIDDEN);
            assert_eq!(
                refused,
                send(&f.router, surface, &absent, "compare", Some(USER)).await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn disclosure_refused_root_does_not_reserve_a_handle_key() -> Result<()> {
    let f = Fixture::new().await?;
    let handle = format!("hdl_{}", ulid::Ulid::new());
    let key = format!("handle:{handle}:mutation:{:020}", 1);
    send(
        &f.router,
        Surface::Root,
        &update("changed"),
        &key,
        Some(ADMIN),
    )
    .await?
    .assert_ok("seed root");
    // Model an existing claim from before identity reservations.
    f.storage
        .delete(&ControlPlaneTxPaths::handle_identity_authority(&handle, 1)?)
        .await?;
    let before = store_cut(&f.backend).await?;
    assert_body_conflict(&f, vec![cancel_run("run-root")], &key, USER, "root").await?;
    assert!(
        before == store_cut(&f.backend).await?,
        "refusal wrote a reservation"
    );
    Ok(())
}

#[tokio::test]
async fn schema_manager_can_distinguish_an_absent_name_but_cannot_manage_the_table() -> Result<()> {
    let f = Fixture::with_managers().await?;
    let absent = catalog_drop_table_request("", "", SCHEMA, "absent");
    for surface in SURFACES {
        let existing = send(
            &f.router,
            surface,
            &drop_table(),
            "existing",
            Some(SCHEMA_MANAGER),
        )
        .await?;
        assert_eq!(existing.status, StatusCode::FORBIDDEN);
        let missing = send(&f.router, surface, &absent, "absent", Some(SCHEMA_MANAGER)).await?;
        assert_eq!(
            missing.status,
            StatusCode::NOT_FOUND,
            "{}",
            missing.message()
        );
    }
    Ok(())
}

#[tokio::test]
async fn lookup_masks_corrupt_claims_and_records() -> Result<()> {
    use std::io::{Read, Seek};

    let mut log = tempfile::tempfile()?;
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(log.try_clone()?)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    for (surface, domain) in [
        (Surface::Apply, ControlPlaneTxDomain::Catalog),
        (Surface::Root, ControlPlaneTxDomain::Root),
    ] {
        let f = Fixture::new().await?;
        send(
            &f.router,
            surface,
            &update("changed"),
            "status",
            Some(ADMIN),
        )
        .await?
        .assert_ok("seed");
        let id = load_idempotency_record(f.backend.clone(), domain, "status")
            .await?
            .tx_id;
        let missing = lookup(&f, surface, &ulid::Ulid::new().to_string(), USER).await?;
        assert_eq!(missing.status, StatusCode::NOT_FOUND);
        for (object, path) in [
            ("claim", ControlPlaneTxPaths::idempotency(domain, "status")),
            ("record", ControlPlaneTxPaths::record(domain, &id)),
        ] {
            let saved = f.storage.get_raw(&path).await?;
            f.put(&path, br#""private-sentinel""#.to_vec()).await?;
            assert_eq!(lookup(&f, surface, &id, USER).await?, missing);
            log.rewind()?;
            let mut logs = String::new();
            log.read_to_string(&mut logs)?;
            let entry = logs
                .lines()
                .find(|line| {
                    line.contains("unreadable transaction lookup evidence")
                        && line.contains(&format!("tx_id={id}"))
                        && line.contains(&format!("object={object}"))
                })
                .context("missing transaction decode warning")?;
            assert!(entry.contains("category=Data"));
            assert!(entry.contains("line=1"));
            assert!(entry.contains("column=18"));
            assert!(!entry.contains("private-sentinel"));
            assert!(!entry.contains("invalid type"));
            assert!(!entry.contains("transactions/"));
            let claim = ControlPlaneTxPaths::idempotency(domain, "status");
            let hash = claim
                .rsplit('/')
                .next()
                .and_then(|file| file.strip_suffix(".json"))
                .context("claim hash")?;
            assert!(!entry.contains(hash));
            f.put(&path, saved.to_vec()).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn lookup_rejects_noncanonical_ids_before_storage() -> Result<()> {
    use arco_proto::arco::controlplane::v1::GetOrchestrationTransactionRequest;
    let f = Fixture::new().await?;
    send(
        &f.router,
        Surface::Root,
        &update("changed"),
        "status",
        Some(ADMIN),
    )
    .await?
    .assert_ok("seed");
    let id = load_idempotency_record(f.backend.clone(), ControlPlaneTxDomain::Root, "status")
        .await?
        .tx_id;
    assert!(
        f.storage
            .head_raw(&ControlPlaneTxPaths::root_super_manifest(&id))
            .await?
            .is_some()
    );
    let missing = ulid::Ulid::new().to_string();
    for surface in [Surface::Root, Surface::Apply] {
        let expected = lookup(&f, surface, &missing, ADMIN).await?;
        assert_eq!(expected.status, StatusCode::NOT_FOUND);
        for bad in support::catalog_grants::malformed_lookup_ids(&id) {
            assert_eq!(lookup(&f, surface, &bad, ADMIN).await?, expected);
        }
    }
    let orch = async |tx_id| {
        post(
            &f.router,
            "/api/v1/transactions/getOrchestrationTransaction",
            &GetOrchestrationTransactionRequest { tx_id },
            "lookup",
            Some(ADMIN),
        )
        .await
    };
    let expected = orch(missing).await?;
    assert_eq!(expected.status, StatusCode::NOT_FOUND);
    for bad in support::catalog_grants::malformed_lookup_ids(&id) {
        assert_eq!(orch(bad).await?, expected);
    }
    Ok(())
}
