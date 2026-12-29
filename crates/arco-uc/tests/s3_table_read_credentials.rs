//! Exact S3 table READ issuance through production permission replay and governance publication.

#![allow(clippy::unwrap_used)] // Fixture construction failures should stop the test.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::metastore::events::{
    CatalogObjectRecord, ExternalLocationRecord, GrantRecord, LifecycleState, MetastoreEvent,
    MetastoreMutation, PrincipalKind, PrincipalRecord, StorageCredentialRecord,
    WorkspaceBindingRecord,
};
use arco_catalog::metastore::ledger::MetastoreLedger;
use arco_catalog::metastore::publish::publish_storage_governance_projection;
use arco_catalog::{
    CatalogReader, CatalogWriter, RegisterTableInSchemaRequest, Tier1Compactor, WriteOptions,
};
use arco_core::audit::{
    AuditAction, AuditEmitter, DecisionAuditKind, DecisionAuditOutcome, DecisionAuditScope,
    DurableAuditSink, TestAuditSink,
};
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use arco_core::{ControlPlaneScope, Result as CoreResult, ScopedStorage};
use arco_uc::context::UnityCatalogRequestContext;
use arco_uc::s3_table_read::{
    R2Jurisdiction, R2TableReadIssuer, R2TableReadTarget, S3TableReadBinding,
    S3TableReadIssueError, S3TableReadIssueRequest, S3TableReadIssuer, S3TableReadProvider,
    S3TableReadSession, S3TableReadVending,
};
use arco_uc::{MetastorePermissionSource, UnityCatalogState, unity_catalog_router};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, Request, StatusCode};
use base64::{Engine, engine::general_purpose};
use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use tower::ServiceExt;

const DIRECTORY: &str = "s3://example-bucket/warehouse/orders/";
const ROLE: &str = "arn:aws:iam::111122223333:role/arco/orders-reader";

#[derive(Clone, Copy)]
enum Reply {
    Valid,
    Failed,
    Incomplete,
    Expired,
    Overlong,
}

struct Issuer {
    calls: Mutex<Vec<(String, String, i32)>>,
    expiration_ms: AtomicI64,
    reply: Reply,
    r2: Option<R2TableReadIssuer>,
    pause: bool,
    called: Notify,
    resume: Notify,
}

impl Issuer {
    fn new(reply: Reply, pause: bool) -> Arc<Self> {
        Arc::new(Self::fixture(reply, pause, None))
    }

    fn r2(binding: &S3TableReadBinding, pause: bool) -> Arc<Self> {
        let S3TableReadProvider::R2(target) = &binding.provider else {
            unreachable!("expected R2 binding");
        };
        let signer =
            R2TableReadIssuer::new(target.clone(), R2_KEY_ID.into(), R2_SECRET.into()).unwrap();
        Arc::new(Self::fixture(Reply::Valid, pause, Some(signer)))
    }

    fn fixture(reply: Reply, pause: bool, r2: Option<R2TableReadIssuer>) -> Self {
        Self {
            calls: Mutex::default(),
            expiration_ms: AtomicI64::default(),
            reply,
            r2,
            pause,
            called: Notify::new(),
            resume: Notify::new(),
        }
    }
}

#[async_trait::async_trait]
impl S3TableReadIssuer for Issuer {
    async fn issue(
        &self,
        request: S3TableReadIssueRequest<'_>,
    ) -> Result<S3TableReadSession, S3TableReadIssueError> {
        let (target, scope, duration) = match &request {
            S3TableReadIssueRequest::Aws {
                role_arn,
                policy,
                duration_seconds,
            } => (*role_arn, *policy, *duration_seconds),
            S3TableReadIssueRequest::R2 {
                target,
                prefix,
                duration_seconds,
            } => (target.account_id.as_str(), *prefix, *duration_seconds),
        };
        let sequence = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((target.into(), scope.into(), duration));
            calls.len()
        };
        self.called.notify_one();
        if self.pause {
            self.resume.notified().await;
        }

        if let Some(signer) = &self.r2 {
            return signer.issue(request).await;
        }

        let expires_at = Utc::now()
            + TimeDelta::seconds(match self.reply {
                Reply::Failed => return Err(S3TableReadIssueError),
                Reply::Expired => -1,
                Reply::Overlong => i64::from(duration) + 1,
                _ => i64::from(duration),
            });
        self.expiration_ms
            .store(expires_at.timestamp_millis(), Ordering::Relaxed);
        let session = S3TableReadSession {
            access_key_id: format!("test-key-{sequence}").into(),
            secret_access_key: "test-secret".into(),
            session_token: match self.reply {
                Reply::Incomplete => " ",
                _ => "test-token",
            }
            .into(),
            expires_at,
        };
        let diagnostics = format!("{session:?}");
        for secret in ["test-key", "test-secret", "test-token"] {
            assert!(!diagnostics.contains(secret));
        }
        Ok(session)
    }
}

struct Fixture {
    storage: ScopedStorage,
    writer: CatalogWriter,
    binding: S3TableReadBinding,
    audit: Arc<TestAuditSink>,
}

impl Fixture {
    async fn new(location: &str, table_type: &str, cloud: &str, grant: bool, bound: bool) -> Self {
        let backend = Arc::new(MemoryBackend::new());
        let storage = ScopedStorage::new(backend, "tenant", "workspace").unwrap();
        let writer = CatalogWriter::new(storage.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
        writer.initialize().await.unwrap();
        writer
            .create_catalog("analytics", None, WriteOptions::default())
            .await
            .unwrap();
        writer
            .create_schema("analytics", "sales", None, WriteOptions::default())
            .await
            .unwrap();
        let table_id = register(&writer, "orders", location, table_type).await;
        let fixture = Self {
            storage,
            writer,
            audit: Arc::new(TestAuditSink::new()),
            binding: S3TableReadBinding {
                tenant: "tenant".into(),
                workspace: "workspace".into(),
                table_id: table_id.parse().unwrap(),
                url: DIRECTORY.into(),
                external_location_id: "orders-location".into(),
                storage_credential_id: "orders-credential".into(),
                provider: S3TableReadProvider::Aws {
                    role_arn: ROLE.into(),
                    region: "us-east-2".into(),
                },
                max_ttl_seconds: 1200,
            },
        };
        fixture
            .append(MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: "reader".into(),
                name: "reader".into(),
                principal_kind: PrincipalKind::User,
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }))
            .await;
        fixture
            .append(MetastoreMutation::CatalogObjectUpserted(
                CatalogObjectRecord {
                    object_id: table_id,
                    object_type: "TABLE".into(),
                    qualified_name: "analytics.sales.orders".into(),
                    owner: "operator".into(),
                    lifecycle_state: LifecycleState::Active,
                    updated_at_ms: 1,
                    properties: BTreeMap::new(),
                },
            ))
            .await;
        if grant {
            fixture.append(fixture.grant(LifecycleState::Active)).await;
        }
        fixture
            .append(fixture.credential(cloud, LifecycleState::Active))
            .await;
        fixture
            .append(MetastoreMutation::ExternalLocationUpserted(
                ExternalLocationRecord {
                    location_id: fixture.binding.external_location_id.clone(),
                    name: "warehouse".into(),
                    url: "s3://example-bucket/warehouse/".into(),
                    credential_id: fixture.binding.storage_credential_id.clone(),
                    owner: "operator".into(),
                    lifecycle_state: LifecycleState::Active,
                    updated_at_ms: 1,
                    properties: BTreeMap::new(),
                },
            ))
            .await;
        if bound {
            fixture
                .append(fixture.workspace_binding(LifecycleState::Active))
                .await;
        }
        fixture.publish().await;
        fixture
    }

    async fn append(&self, mutation: MetastoreMutation) {
        let ledger = MetastoreLedger::new(self.storage.clone()).unwrap();
        let sequence = ledger
            .latest_watermark()
            .await
            .unwrap()
            .map_or(1, |head| head.sequence + 1);
        let scope = ControlPlaneScope::workspace_alias("tenant", "workspace").unwrap();
        ledger
            .append_event(&MetastoreEvent::new_scoped(
                &scope,
                format!("test_event_{sequence:03}"),
                sequence,
                mutation,
            ))
            .await
            .unwrap();
    }

    async fn publish(&self) {
        publish_storage_governance_projection(&self.storage)
            .await
            .unwrap();
    }

    fn grant(&self, lifecycle_state: LifecycleState) -> MetastoreMutation {
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: "orders-select".into(),
            object_id: self.binding.table_id.to_string(),
            object_type: "TABLE".into(),
            principal_id: "reader".into(),
            privilege: "SELECT".into(),
            owner: "operator".into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            identity_cut: None,
        })
    }

    fn workspace_binding(&self, lifecycle_state: LifecycleState) -> MetastoreMutation {
        MetastoreMutation::WorkspaceBindingUpserted(WorkspaceBindingRecord {
            binding_id: "warehouse-binding".into(),
            workspace_id: "workspace".into(),
            object_id: self.binding.external_location_id.clone(),
            object_type: "EXTERNAL_LOCATION".into(),
            owner: "operator".into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        })
    }

    fn credential(&self, cloud: &str, lifecycle_state: LifecycleState) -> MetastoreMutation {
        MetastoreMutation::StorageCredentialUpserted(StorageCredentialRecord {
            credential_id: self.binding.storage_credential_id.clone(),
            name: "orders".into(),
            cloud: cloud.into(),
            owner: "operator".into(),
            lifecycle_state,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            secret_material_ref: None,
            encrypted_payload: None,
        })
    }

    fn router(&self, vending: Option<(S3TableReadBinding, Arc<Issuer>)>) -> Router {
        unity_catalog_router(self.state(vending))
    }

    fn state(&self, vending: Option<(S3TableReadBinding, Arc<Issuer>)>) -> UnityCatalogState {
        let backend = self.storage.backend();
        UnityCatalogState::new(backend.clone())
            .with_permission_source(Arc::new(MetastorePermissionSource::new(backend.clone())))
            .with_audit_emitter(AuditEmitter::with_test_sink(self.audit.clone()))
            .with_s3_table_read(
                vending.map(|(binding, issuer)| S3TableReadVending::new(binding, issuer).unwrap()),
            )
    }
}

async fn register(writer: &CatalogWriter, name: &str, url: &str, table_type: &str) -> String {
    writer
        .register_table_in_schema(
            "analytics",
            "sales",
            RegisterTableInSchemaRequest {
                name: name.into(),
                description: None,
                location: Some(url.into()),
                format: Some("delta".into()),
                table_type: Some(table_type.into()),
                properties: None,
                columns: vec![],
            },
            WriteOptions::default(),
        )
        .await
        .unwrap()
        .id
}

async fn register_parquet(
    fixture: &Fixture,
    name: &str,
    location: &str,
    properties: Option<BTreeMap<String, String>>,
) {
    let table = fixture
        .writer
        .register_table_in_schema(
            "analytics",
            "sales",
            RegisterTableInSchemaRequest {
                name: name.into(),
                description: None,
                location: Some(location.into()),
                format: Some("parquet".into()),
                table_type: Some("EXTERNAL".into()),
                properties,
                columns: vec![],
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    let current = CatalogReader::new(fixture.storage.clone())
        .get_table_by_id(&table.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.location.as_deref(), Some(location));
}

async fn request(
    router: Router,
    table_id: impl ToString,
    workspace: &str,
    operation: &str,
    ttl: u64,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = Request::post("/temporary-table-credentials")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "table_id": table_id.to_string(), "operation": operation, "requested_ttl_seconds": ttl
            })
            .to_string(),
        ))
        .unwrap();
    request.extensions_mut().insert(UnityCatalogRequestContext {
        tenant: "tenant".into(),
        workspace: workspace.into(),
        user_id: Some("reader".into()),
        request_id: "same-request-id".into(),
        idempotency_key: Some("same-idempotency-key".into()),
    });
    let response = router.oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, 65536).await.unwrap();
    (
        parts.status,
        parts.headers,
        serde_json::from_slice(&body).unwrap(),
    )
}

#[tokio::test]
async fn read_returns_uc_wire_session_and_fresh_renewal() {
    let fixture = Fixture::new(
        DIRECTORY.trim_end_matches('/'),
        "EXTERNAL",
        "s3",
        true,
        true,
    )
    .await;
    register(
        &fixture.writer,
        "archive",
        "s3://example-bucket/warehouse/orders-backup/",
        "EXTERNAL",
    )
    .await;
    let issuer = Issuer::new(Reply::Valid, false);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    for sequence in 1..=2 {
        let (status, headers, response) = request(
            router.clone(),
            fixture.binding.table_id,
            "workspace",
            "READ",
            7200,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{response}");
        assert_eq!(headers["cache-control"], "no-store");
        assert_eq!(headers["x-request-id"], "same-request-id");
        let mut expected: Value =
            serde_json::from_str(include_str!("fixtures/catalog-sts-read-response.json")).unwrap();
        expected["expiration_time"] = json!(issuer.expiration_ms.load(Ordering::Relaxed));
        expected["aws_temp_credentials"]["access_key_id"] = json!(format!("test-key-{sequence}"));
        assert_eq!(response, expected);
    }
    let schema: Value =
        serde_yaml::from_str(include_str!("fixtures/unitycatalog-openapi.yaml")).unwrap();
    let schemas = &schema["components"]["schemas"];
    assert_eq!(
        schemas["TemporaryCredentials"]["properties"]["aws_temp_credentials"]["$ref"],
        "#/components/schemas/AwsCredentials"
    );
    assert_eq!(
        schemas["TemporaryCredentials"]["properties"]["expiration_time"]["format"],
        "int64"
    );
    let generated = serde_json::to_value(arco_uc::openapi::openapi()).unwrap();
    let published = &generated["components"]["schemas"];
    for field in ["aws_temp_credentials", "expiration_time", "url"] {
        assert!(
            published["TemporaryCredentials"]["properties"]
                .get(field)
                .is_some()
        );
    }
    let aws_properties = |schema: &Value| {
        schema["AwsCredentials"]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(aws_properties(published), aws_properties(schemas));

    let calls = issuer.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for (role, policy, duration) in &*calls {
        assert_eq!(role, ROLE);
        assert_eq!(*duration, 1200);
        let policy: Value = serde_json::from_str(policy).unwrap();
        assert_eq!(
            policy["Statement"][0],
            json!({"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::example-bucket/warehouse/orders/*"})
        );
        assert_eq!(
            policy["Statement"][1],
            json!({"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::example-bucket","Condition":{"StringLike":{"s3:prefix":"warehouse/orders/*"}}})
        );
        assert_eq!(policy["Statement"].as_array().unwrap().len(), 6);
        assert_eq!(
            policy["Statement"][2]["NotAction"],
            json!(["s3:GetObject", "s3:ListBucket"])
        );
        assert_eq!(
            policy["Statement"][3]["NotResource"],
            policy["Statement"][0]["Resource"]
        );
        assert_eq!(
            policy["Statement"][4]["NotResource"],
            policy["Statement"][1]["Resource"]
        );
        assert_eq!(
            policy["Statement"][5]["Condition"]["StringNotLike"],
            policy["Statement"][1]["Condition"]["StringLike"]
        );
        assert!(
            policy["Statement"].as_array().unwrap()[2..]
                .iter()
                .all(|statement| statement["Effect"] == "Deny")
        );
    }
    drop(calls);
    assert_eq!(
        fixture
            .audit
            .events()
            .iter()
            .map(|e| e.action)
            .collect::<Vec<_>>(),
        [AuditAction::CredVendAllow; 2]
    );
    assert!(!format!("{:?}", fixture.audit.events()).contains("test-token"));
}

#[tokio::test]
async fn nonissuance_paths_and_invalid_bindings_never_call_issuer() {
    let issuer = Issuer::new(Reply::Valid, false);
    for (location, table_type, cloud, grant, bound, expected) in [
        (
            DIRECTORY,
            "EXTERNAL",
            "s3",
            false,
            true,
            StatusCode::FORBIDDEN,
        ),
        (
            DIRECTORY,
            "EXTERNAL",
            "s3",
            true,
            false,
            StatusCode::FORBIDDEN,
        ),
        (
            DIRECTORY,
            "MANAGED",
            "s3",
            true,
            true,
            StatusCode::FORBIDDEN,
        ),
        (
            DIRECTORY,
            "EXTERNAL",
            "gcs",
            true,
            true,
            StatusCode::FORBIDDEN,
        ),
        (
            "s3://example-bucket/warehouse/orders*/",
            "EXTERNAL",
            "s3",
            true,
            true,
            StatusCode::FORBIDDEN,
        ),
    ] {
        let fixture = Fixture::new(location, table_type, cloud, grant, bound).await;
        let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
        let (status, _, body) =
            request(router, fixture.binding.table_id, "workspace", "READ", 1200).await;
        assert_eq!(status, expected, "{body}");
    }

    assert!(issuer.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn legacy_responses_and_stale_or_shared_bindings_skip_aws() {
    let issuer = Issuer::new(Reply::Valid, false);
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let (status, _, body) = request(
        fixture.router(None),
        fixture.binding.table_id,
        "workspace",
        "READ",
        1200,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["decision"], "allow");
    assert!(body.get("aws_temp_credentials").is_none());

    let mut other_scope = fixture.binding.clone();
    other_scope.workspace = "different".into();
    let (status, _, body) = request(
        fixture.router(Some((other_scope, issuer.clone()))),
        fixture.binding.table_id,
        "workspace",
        "READ",
        1200,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("aws_temp_credentials").is_none());

    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    for (workspace, operation, ttl, expected) in [
        ("other", "READ", 1200, StatusCode::SERVICE_UNAVAILABLE),
        ("workspace", "READ_WRITE", 1200, StatusCode::BAD_REQUEST),
        ("workspace", "WRITE", 1200, StatusCode::FORBIDDEN),
        ("workspace", "READ", 899, StatusCode::FORBIDDEN),
    ] {
        let (status, _, body) = request(
            router.clone(),
            fixture.binding.table_id,
            workspace,
            operation,
            ttl,
        )
        .await;
        assert_eq!(status, expected, "{body}");
    }
    let mut mismatched = fixture.binding.clone();
    mismatched.storage_credential_id = "different".into();
    let (status, _, _) = request(
        fixture.router(Some((mismatched, issuer.clone()))),
        fixture.binding.table_id,
        "workspace",
        "READ",
        1200,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    register(
        &fixture.writer,
        "shared",
        "s3://example-bucket/warehouse/orders/day=1",
        "EXTERNAL",
    )
    .await;
    let (status, _, _) = request(
        router.clone(),
        fixture.binding.table_id,
        "workspace",
        "READ",
        1200,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    fixture
        .append(fixture.credential("s3", LifecycleState::Disabled))
        .await;
    let (status, _, _) = request(
        router.clone(),
        fixture.binding.table_id,
        "workspace",
        "READ",
        1200,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    fixture.publish().await;
    let (status, _, _) = request(router, fixture.binding.table_id, "workspace", "READ", 1200).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(issuer.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provider_failure_and_invalid_sessions_are_redacted_and_audited_as_denials() {
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let sink = DurableAuditSink::new(fixture.storage.backend().clone());
    let mut seen_attempts = BTreeSet::new();
    for (reply, known_mints) in [
        (Reply::Failed, 0),
        (Reply::Incomplete, 1),
        (Reply::Expired, 2),
        (Reply::Overlong, 3),
    ] {
        let issuer = Issuer::new(reply, false);
        let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
        let (status, _, body) =
            request(router, fixture.binding.table_id, "workspace", "READ", 1200).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"]["message"], "credential_provider_failed");
        assert!(body.get("aws_temp_credentials").is_none());
        let outcomes = fixture
            .storage
            .list("decision-audit/v1/outcomes/")
            .await
            .unwrap();
        assert_eq!(outcomes.len(), known_mints);
        assert!(body.get("expiration_time").is_none());

        let records = sink.read_records(fixture.storage.scope()).await.unwrap();
        let attempt = records
            .iter()
            .find(|record| {
                *record.kind() == DecisionAuditKind::Attempt && !seen_attempts.contains(record.id())
            })
            .unwrap();
        seen_attempts.insert(attempt.id().to_owned());
        assert_eq!(
            sink.attempt_outcome(attempt).await.unwrap(),
            (known_mints != 0).then_some(DecisionAuditOutcome::Committed)
        );

        assert_eq!(issuer.calls.lock().unwrap().len(), 1);
        assert_eq!(
            fixture.audit.last().unwrap().action,
            AuditAction::CredVendDeny
        );
    }
    assert_eq!(fixture.audit.len(), 4);
    assert!(!format!("{:?}", fixture.audit.events()).contains("test-secret"));
}

#[tokio::test]
async fn discards_provider_session_after_concurrent_grant_binding_or_catalog_change() {
    for change in ["grant", "binding", "table"] {
        let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
        let issuer = Issuer::new(Reply::Valid, true);
        let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
        let pending = tokio::spawn(request(
            router,
            fixture.binding.table_id,
            "workspace",
            "READ",
            1200,
        ));
        tokio::time::timeout(Duration::from_secs(10), issuer.called.notified())
            .await
            .unwrap();
        match change {
            "grant" => {
                fixture
                    .append(fixture.grant(LifecycleState::Disabled))
                    .await;
            }
            "binding" => {
                fixture
                    .append(fixture.workspace_binding(LifecycleState::Disabled))
                    .await;
            }
            _ => {
                register(&fixture.writer, "shared", DIRECTORY, "EXTERNAL").await;
            }
        }
        fixture.publish().await;
        issuer.resume.notify_one();
        let (status, _, body) = pending.await.unwrap();
        let expected = if change == "table" {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        assert_eq!(status, expected, "{change}: {body}");
        assert_eq!(issuer.calls.lock().unwrap().len(), 1);
        assert!(body.get("aws_temp_credentials").is_none());
        assert_eq!(
            fixture
                .audit
                .events()
                .iter()
                .map(|e| e.action)
                .collect::<Vec<_>>(),
            [AuditAction::CredVendDeny]
        );
    }
}

struct AuditWrites {
    storage: Arc<dyn StorageBackend>,
    fail: bool,
    on_outcome: bool,
    entered: Notify,
    resume: Notify,
}

#[async_trait::async_trait]
impl StorageBackend for AuditWrites {
    async fn get(&self, path: &str) -> CoreResult<Bytes> {
        self.storage.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> CoreResult<Bytes> {
        self.storage.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> CoreResult<WriteResult> {
        if path.contains("/decision-audit/v1/outcomes/") == self.on_outcome {
            if self.fail {
                return Err(arco_core::Error::storage("audit-backend-sentinel"));
            }
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.storage.put(path, data, condition).await
    }

    async fn delete(&self, path: &str) -> CoreResult<()> {
        self.storage.delete(path).await
    }

    async fn list(&self, path: &str) -> CoreResult<Vec<ObjectMeta>> {
        self.storage.list(path).await
    }

    async fn head(&self, path: &str) -> CoreResult<Option<ObjectMeta>> {
        self.storage.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> CoreResult<String> {
        self.storage.signed_url(path, expiry).await
    }
}

#[tokio::test]
async fn mint_requires_a_durable_attempt_before_the_issuer() {
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let issuer = Issuer::new(Reply::Valid, true);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    let pending = tokio::spawn(request(
        router,
        fixture.binding.table_id,
        "workspace",
        "READ",
        900,
    ));
    tokio::time::timeout(Duration::from_secs(5), issuer.called.notified())
        .await
        .unwrap();
    let attempts = fixture
        .storage
        .list("decision-audit/v1/attempts/")
        .await
        .unwrap();
    let [attempt] = attempts.as_slice() else {
        panic!("expected one durable mint attempt");
    };
    let id = attempt
        .as_str()
        .strip_prefix("decision-audit/v1/attempts/")
        .unwrap()
        .strip_suffix(".json")
        .unwrap();
    let sink = DurableAuditSink::new(fixture.storage.backend().clone());
    let audit = sink
        .load_attempt(&DecisionAuditScope::new(fixture.storage.scope()), id)
        .await
        .unwrap();
    assert_eq!(*audit.kind(), DecisionAuditKind::Attempt);
    assert_eq!(audit.fields().reason, "s3_table_read_admitted");
    assert_eq!(audit.fields().operation, "uc_s3_table_read_mint");
    assert_eq!(sink.attempt_outcome(&audit).await.unwrap(), None);
    assert!(fixture.audit.events().is_empty());
    issuer.resume.notify_one();
    let (status, _, body) = pending.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{status}");
    assert!(body.get("aws_temp_credentials").is_some());
    assert_eq!(issuer.calls.lock().unwrap()[0].2, 900);
    assert_eq!(
        sink.attempt_outcome(&audit).await.unwrap(),
        Some(DecisionAuditOutcome::Committed)
    );
    let response_event = fixture.audit.events().pop().unwrap();
    assert_ne!(response_event.event_id, id);
    assert_eq!(response_event.request_id, audit.fields().request_id);
    assert_eq!(
        response_event.decision_reason,
        "s3_table_read_response_prepared"
    );
}

#[tokio::test]
async fn audit_failure_or_revocation_during_admission_withholds_credentials() {
    for fail in [true, false] {
        let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
        let issuer = Issuer::new(Reply::Valid, false);
        let audit = Arc::new(AuditWrites {
            storage: fixture.storage.backend().clone(),
            fail,
            on_outcome: false,
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let state = fixture
            .state(Some((fixture.binding.clone(), issuer.clone())))
            .with_durable_audit(Arc::new(DurableAuditSink::new(audit.clone())));
        let pending = tokio::spawn(request(
            unity_catalog_router(state),
            fixture.binding.table_id,
            "workspace",
            "READ",
            1200,
        ));
        if !fail {
            tokio::time::timeout(Duration::from_secs(5), audit.entered.notified())
                .await
                .unwrap();
            fixture
                .append(fixture.grant(LifecycleState::Disabled))
                .await;
            fixture.publish().await;
            audit.resume.notify_one();
        }
        let (status, _, body) = pending.await.unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let reason = if fail {
            "audit_unavailable"
        } else {
            "credential_scope_unavailable"
        };
        assert_eq!(body["error"]["message"], reason);
        assert!(body.get("aws_temp_credentials").is_none());
        assert!(body.get("expiration_time").is_none());
        assert!(!body.to_string().contains("audit-backend-sentinel"));
        let outcomes = fixture
            .storage
            .list("decision-audit/v1/outcomes/")
            .await
            .unwrap();
        assert_eq!(outcomes.len(), usize::from(!fail));
        assert!(issuer.calls.lock().unwrap().is_empty());
        assert_eq!(
            fixture.audit.events().pop().unwrap().action,
            AuditAction::CredVendDeny
        );
        assert_eq!(fixture.audit.events().len(), 1);
    }
}

#[tokio::test]
async fn rechecks_disclosure_after_recording_the_mint_outcome() {
    for fail in [true, false] {
        let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
        let issuer = Issuer::new(Reply::Valid, false);
        let audit = Arc::new(AuditWrites {
            storage: fixture.storage.backend().clone(),
            fail,
            on_outcome: true,
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let state = fixture
            .state(Some((fixture.binding.clone(), issuer.clone())))
            .with_durable_audit(Arc::new(DurableAuditSink::new(audit.clone())));
        let pending = tokio::spawn(request(
            unity_catalog_router(state),
            fixture.binding.table_id,
            "workspace",
            "READ",
            1200,
        ));
        if !fail {
            tokio::time::timeout(Duration::from_secs(5), audit.entered.notified())
                .await
                .unwrap();
            fixture
                .append(fixture.grant(LifecycleState::Disabled))
                .await;
            fixture.publish().await;
            audit.resume.notify_one();
        }
        let (status, _, body) = pending.await.unwrap();
        let outcomes = fixture
            .storage
            .list("decision-audit/v1/outcomes/")
            .await
            .unwrap();
        let action = fixture.audit.events().pop().unwrap().action;
        assert_eq!(issuer.calls.lock().unwrap().len(), 1);
        if fail {
            assert!(outcomes.is_empty());
            assert_eq!(status, StatusCode::OK);
            assert_eq!(action, AuditAction::CredVendAllow);
        } else {
            assert_eq!(outcomes.len(), 1);
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body["error"]["message"], "credential_scope_unavailable");
            assert!(body.get("aws_temp_credentials").is_none());
            assert!(body.get("expiration_time").is_none());
            assert_eq!(action, AuditAction::CredVendDeny);
        }
        assert_eq!(fixture.audit.events().len(), 1);
    }
}

#[tokio::test]
async fn configured_table_uuid_accepts_equivalent_wire_forms_only_on_the_opted_in_route() {
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let issuer = Issuer::new(Reply::Valid, false);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    let id = fixture.binding.table_id;
    let uppercase = id.to_string().to_ascii_uppercase();
    for form in [
        uppercase.clone(),
        id.simple().to_string(),
        id.braced().to_string(),
        id.urn().to_string(),
    ] {
        let (status, _, body) = request(router.clone(), form, "workspace", "read", 1200).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.get("aws_temp_credentials").is_some());
    }
    let (status, _, body) =
        request(fixture.router(None), uppercase, "workspace", "READ", 1200).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body.get("aws_temp_credentials").is_none());
    assert_eq!(issuer.calls.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn rejects_registered_s3_uri_and_http_aliases_before_minting() {
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let issuer = Issuer::new(Reply::Valid, false);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    for path in [
        "https://example-bucket.s3.us-east-2.amazonaws.com/warehouse/orders/",
        "https://s3.us-east-2.amazonaws.com/example-bucket/warehouse/orders/",
        "https://example-bucket.s3.dualstack.us-east-2.amazonaws.com/warehouse/orders/",
        "s3a://example-bucket/warehouse/orders/day=1",
    ] {
        register(&fixture.writer, "shared", path, "EXTERNAL").await;
        let (status, _, body) = request(
            router.clone(),
            fixture.binding.table_id,
            "workspace",
            "READ",
            1200,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {body}");
        assert!(body.get("aws_temp_credentials").is_none());
        fixture
            .writer
            .drop_table_in_schema_transaction(
                "analytics",
                "sales",
                "shared",
                WriteOptions::default(),
            )
            .await
            .unwrap();
        fixture.publish().await;
    }
    assert!(issuer.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rejects_ambiguous_registered_s3_keys_before_minting() {
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let issuer = Issuer::new(Reply::Valid, false);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    for location in [
        "s3://example-bucket/%2577arehouse/orders/",
        "s3a://example-bucket/%77arehouse/orders-backup/",
        "s3://example-bucket/warehouse%2Forders/",
        r"s3://example-bucket/warehouse\orders/",
        "s3://example-bucket/warehouse/./orders/",
        "s3://example-bucket/warehouse//orders/",
        "https://example-bucket.s3.amazonaws.com/warehouse/%2e/orders/",
        r"https://example-bucket.s3.amazonaws.com/warehouse\orders/",
        "https://example-bucket.s3.amazonaws.com/warehouse//orders/",
        "https://%65xample-bucket.s3.amazonaws.com/warehouse/orders/",
        "ht\ttps://example-bucket.s3.amazonaws.com/warehouse/orders/",
        "\u{1}https://example-bucket.s3.amazonaws.com/warehouse/orders/",
        "https://s3.us-east-2.amazonaws.com/%65xample-bucket/warehouse/orders/",
        "https://s3.us-east-2.amazonaws.com/another-bucket/../example-bucket/warehouse/orders/",
        "https://s3.us-east-2.amazonaws.com//example-bucket/warehouse/orders/",
    ] {
        register_parquet(&fixture, "ambiguous", location, None).await;
        let (status, _, body) = request(
            router.clone(),
            fixture.binding.table_id,
            "workspace",
            "READ",
            1200,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{location}: {body}");
        assert!(body.get("aws_temp_credentials").is_none());
        assert!(issuer.calls.lock().unwrap().is_empty(), "{location}");
        fixture
            .writer
            .drop_table_in_schema_transaction(
                "analytics",
                "sales",
                "ambiguous",
                WriteOptions::default(),
            )
            .await
            .unwrap();
        fixture.publish().await;
    }
    for (name, location) in [
        ("uri", "s3://example-bucket/warehouse/orders-backup/"),
        (
            "http",
            "https://s3.us-east-2.amazonaws.com/example-bucket/warehouse/orders-archive/",
        ),
        ("other_provider", "gs://example-bucket/warehouse/orders/"),
    ] {
        register_parquet(&fixture, name, location, None).await;
    }
    let (status, _, body) =
        request(router, fixture.binding.table_id, "workspace", "READ", 1200).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["url"], DIRECTORY);
    assert_eq!(issuer.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn relative_locations_require_a_root_and_must_be_disjoint_under_it() {
    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let issuer = Issuer::new(Reply::Valid, false);
    for (location, properties) in [
        ("warehouse/orders/", None),
        (
            "gs://other-bucket/sales/",
            Some(BTreeMap::from([(
                "write.data.path".into(),
                "warehouse/orders/day=1".into(),
            )])),
        ),
    ] {
        register_parquet(&fixture, "relative", location, properties).await;
        for root in [Some("s3://example-bucket"), None, Some("gs://other-bucket")] {
            let mut state = fixture.state(Some((fixture.binding.clone(), issuer.clone())));
            state.config.table_read_storage_root = root.map(str::to_owned);
            let (status, _, body) = request(
                unity_catalog_router(state),
                fixture.binding.table_id,
                "workspace",
                "READ",
                1200,
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{root:?}: {body}");
            assert!(body.get("aws_temp_credentials").is_none());
        }
        fixture
            .writer
            .drop_table_in_schema_transaction(
                "analytics",
                "sales",
                "relative",
                WriteOptions::default(),
            )
            .await
            .unwrap();
        fixture.publish().await;
    }
    assert!(issuer.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn dropped_uuid_cannot_vend_with_or_without_a_replacement() {
    for replacement in [
        None,
        Some("s3://example-bucket/warehouse/orders-backup/"),
        Some(DIRECTORY),
    ] {
        let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
        let issuer = Issuer::new(Reply::Valid, false);
        let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
        fixture
            .writer
            .drop_table_in_schema_transaction(
                "analytics",
                "sales",
                "orders",
                WriteOptions::default(),
            )
            .await
            .unwrap();
        if let Some(location) = replacement {
            let id = register(&fixture.writer, "orders", location, "EXTERNAL").await;
            assert_ne!(id, fixture.binding.table_id.to_string());
        }
        fixture.publish().await;
        assert!(
            CatalogReader::new(fixture.storage.clone())
                .get_table_by_id(&fixture.binding.table_id.to_string())
                .await
                .unwrap()
                .is_none()
        );
        let (status, _, body) =
            request(router, fixture.binding.table_id, "workspace", "READ", 1200).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{replacement:?}: {body}");
        assert_eq!(
            body["error"]["message"],
            "credential_scope_denied:s3_table_read_binding_mismatch"
        );
        assert!(body.get("aws_temp_credentials").is_none());
        assert!(issuer.calls.lock().unwrap().is_empty());
    }
}

const R2_ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
const R2_KEY_ID: &str = "synthetic-r2-parent-key-id";
const R2_SECRET: &str = "synthetic-r2-parent-secret";

impl Fixture {
    async fn r2(location: &str, cloud: &str) -> Self {
        let mut fixture = Self::new(location, "EXTERNAL", cloud, true, true).await;
        fixture.binding.provider = S3TableReadProvider::R2(R2TableReadTarget {
            account_id: R2_ACCOUNT.into(),
            bucket: "example-bucket".into(),
            jurisdiction: Some(R2Jurisdiction::Eu),
        });
        fixture
    }
}

fn r2_jwt(body: &Value) -> (String, Value) {
    let session = &body["aws_temp_credentials"];
    assert!(session["access_key_id"] == R2_KEY_ID);
    let token = general_purpose::STANDARD
        .decode(session["session_token"].as_str().unwrap())
        .unwrap();
    let jwt = String::from_utf8(token).unwrap();
    let jwt = jwt.strip_prefix("jwt/").unwrap();
    let payload = jwt.split('.').nth(1).unwrap();
    let claims =
        serde_json::from_slice(&general_purpose::URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
    assert!(session["secret_access_key"] == hex::encode(Sha256::digest(jwt.as_bytes())));
    (jwt.to_owned(), claims)
}

fn assert_no_session(body: &Value) {
    assert!(body.get("aws_temp_credentials").is_none());
    assert!(body.get("expiration_time").is_none());
    assert!(!body.to_string().contains(R2_SECRET));
}

#[tokio::test]
async fn r2_read_scopes_object_keys_and_reports_jwt_expiry() {
    let fixture = Fixture::r2(DIRECTORY, "r2").await;
    // The sibling differs by a suffix and would match a prefix missing its final slash.
    register(
        &fixture.writer,
        "sibling",
        "s3://example-bucket/warehouse/orders-archive/",
        "EXTERNAL",
    )
    .await;
    let issuer = Issuer::r2(&fixture.binding, false);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    let (status, _, body) = request(
        router.clone(),
        fixture.binding.table_id,
        "workspace",
        "READ",
        899,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_no_session(&body);
    assert!(issuer.calls.lock().unwrap().is_empty());

    for (requested, ttl) in [(900, 900), (7200, 1200)] {
        let request_started_at = Utc::now().timestamp_millis();
        let (status, headers, body) = request(
            router.clone(),
            fixture.binding.table_id,
            "workspace",
            "READ",
            requested,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["cache-control"], "no-store");
        assert_eq!(body["url"], DIRECTORY);
        assert_eq!(body.as_object().unwrap().len(), 3);
        let (_, claims) = r2_jwt(&body);
        assert_eq!(claims["sub"], R2_ACCOUNT);
        assert_eq!(
            claims["aud"],
            format!("{R2_ACCOUNT}.eu.r2.cloudflarestorage.com")
        );
        assert_eq!(claims["bucket"], "example-bucket");
        assert_eq!(
            claims["actions"],
            json!(["GetObject", "HeadObject", "ListObjectsV2"])
        );
        assert_eq!(
            claims["paths"],
            json!({"prefixPaths": ["warehouse/orders/"], "objectPaths": []})
        );
        let prefix = claims["paths"]["prefixPaths"][0].as_str().unwrap();
        assert!("warehouse/orders/_delta_log/000.json".starts_with(prefix));
        assert!(!"warehouse/orders-archive/file".starts_with(prefix));
        let expiration = claims["exp"].as_i64().unwrap();
        assert_eq!(expiration - claims["iat"].as_i64().unwrap(), ttl);
        assert_eq!(body["expiration_time"], expiration * 1000);
        assert!(expiration * 1000 <= request_started_at + 3_600_000);
    }
    assert_eq!(issuer.calls.lock().unwrap().len(), 2);

    let mut binding = fixture.binding.clone();
    binding.max_ttl_seconds = 3600;
    let request_started_at = Utc::now().timestamp_millis();
    let (status, _, body) = request(
        fixture.router(Some((binding, issuer.clone()))),
        fixture.binding.table_id,
        "workspace",
        "READ",
        7200,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, claims) = r2_jwt(&body);
    let expiration = claims["exp"].as_i64().unwrap();
    assert!((900..=3590).contains(&(expiration - claims["iat"].as_i64().unwrap())));
    assert!(expiration * 1000 <= request_started_at + 3_600_000);
}

#[tokio::test]
async fn r2_wrong_bucket_https_identity_and_cloud_crossover_do_not_issue() {
    for (url, cloud) in [
        ("s3://other-bucket/warehouse/orders/", "r2"),
        (
            "https://ffffffffffffffffffffffffffffffff.eu.r2.cloudflarestorage.com/example-bucket/warehouse/orders/",
            "r2",
        ),
        (DIRECTORY, "aws"),
        (DIRECTORY, "s3"),
        (DIRECTORY, "R2"),
    ] {
        let fixture = Fixture::r2(url, cloud).await;
        let issuer = Issuer::r2(&fixture.binding, false);
        let (status, _, body) = request(
            fixture.router(Some((fixture.binding.clone(), issuer.clone()))),
            fixture.binding.table_id,
            "workspace",
            "READ",
            1200,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{url} {cloud}");
        assert_no_session(&body);
        assert!(issuer.calls.lock().unwrap().is_empty());
    }

    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "r2", true, true).await;
    let issuer = Issuer::new(Reply::Valid, false);
    let (status, _, body) = request(
        fixture.router(Some((fixture.binding.clone(), issuer.clone()))),
        fixture.binding.table_id,
        "workspace",
        "READ",
        1200,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_no_session(&body);
    assert!(issuer.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn r2_uri_overlap_blocks_only_the_r2_provider() {
    let alias = "r2://example-bucket/warehouse/orders/day=1";
    let fixture = Fixture::r2(DIRECTORY, "r2").await;
    let issuer = Issuer::r2(&fixture.binding, false);
    register_parquet(&fixture, "overlap", alias, None).await;
    let (status, _, body) = request(
        fixture.router(Some((fixture.binding.clone(), issuer.clone()))),
        fixture.binding.table_id,
        "workspace",
        "READ",
        900,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body["error"]["message"],
        "credential_scope_denied:s3_table_read_binding_mismatch"
    );
    assert_no_session(&body);
    assert!(issuer.calls.lock().unwrap().is_empty());

    let fixture = Fixture::new(DIRECTORY, "EXTERNAL", "s3", true, true).await;
    let issuer = Issuer::new(Reply::Valid, false);
    register_parquet(&fixture, "unrelated", alias, None).await;
    let (status, _, body) = request(
        fixture.router(Some((fixture.binding.clone(), issuer.clone()))),
        fixture.binding.table_id,
        "workspace",
        "READ",
        900,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("aws_temp_credentials").is_some());
    assert_eq!(issuer.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn r2_overlapping_https_aliases_block_issuance() {
    let fixture = Fixture::r2(DIRECTORY, "r2").await;
    let issuer = Issuer::r2(&fixture.binding, false);
    let read = || {
        request(
            fixture.router(Some((fixture.binding.clone(), issuer.clone()))),
            fixture.binding.table_id,
            "workspace",
            "READ",
            900,
        )
    };
    let hosts = [
        format!("{R2_ACCOUNT}.r2.cloudflarestorage.com"),
        format!("{R2_ACCOUNT}.eu.r2.cloudflarestorage.com"),
        format!("{R2_ACCOUNT}.fedramp.r2.cloudflarestorage.com"),
        format!("{R2_ACCOUNT}.us.r2.cloudflarestorage.com"),
        format!(
            "{}.EU.R2.CLOUDFLARESTORAGE.COM",
            R2_ACCOUNT.to_ascii_uppercase()
        ),
        format!("{R2_ACCOUNT}.eu.r2.cloudflarestorage.com:443"),
        format!("{R2_ACCOUNT}.eu.r2.cloudflarestorage.com."),
    ];

    for (index, host) in hosts.iter().enumerate() {
        register_parquet(
            &fixture,
            &format!("sibling{index}"),
            &format!("https://{host}/example-bucket/warehouse/orders-archive/"),
            None,
        )
        .await;
    }
    let (status, _, body) = read().await;
    assert_eq!(status, StatusCode::OK);
    r2_jwt(&body);
    assert_eq!(issuer.calls.lock().unwrap().len(), 1);

    let overlaps = hosts
        .iter()
        .map(|host| format!("https://{host}/example-bucket/warehouse/orders/day=1"));
    let ambiguous = [
        format!(
            "https://{R2_ACCOUNT}.eu.r2.cloudflarestorage.com/example-bucket/warehouse/%6frders/day=1"
        ),
        format!(
            "https://example-bucket.{R2_ACCOUNT}.eu.r2.cloudflarestorage.com/warehouse/orders/day=1"
        ),
    ];
    for alias in overlaps.chain(ambiguous) {
        register_parquet(&fixture, "overlap", &alias, None).await;
        let (status, _, body) = read().await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{alias}");
        assert_eq!(
            body["error"]["message"],
            "credential_scope_denied:s3_table_read_binding_mismatch"
        );
        assert_no_session(&body);
        fixture
            .writer
            .drop_table_in_schema_transaction(
                "analytics",
                "sales",
                "overlap",
                WriteOptions::default(),
            )
            .await
            .unwrap();
        fixture.publish().await;
    }
    assert_eq!(issuer.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn r2_revoke_before_or_during_issue_and_regrant() {
    let fixture = Fixture::r2(DIRECTORY, "r2").await;
    let issuer = Issuer::r2(&fixture.binding, false);
    let router = fixture.router(Some((fixture.binding.clone(), issuer.clone())));
    let read = |router| request(router, fixture.binding.table_id, "workspace", "READ", 900);

    let (status, _, first) = read(router.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let (first_jwt, _) = r2_jwt(&first);

    fixture
        .append(fixture.grant(LifecycleState::Disabled))
        .await;
    fixture.publish().await;
    let (status, _, body) = read(router.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_no_session(&body);
    assert_eq!(issuer.calls.lock().unwrap().len(), 1);

    fixture.append(fixture.grant(LifecycleState::Active)).await;
    fixture.publish().await;
    let paused = Issuer::r2(&fixture.binding, true);
    let paused_router = fixture.router(Some((fixture.binding.clone(), paused.clone())));
    let pending = tokio::spawn(request(
        paused_router,
        fixture.binding.table_id,
        "workspace",
        "READ",
        900,
    ));
    tokio::time::timeout(Duration::from_secs(5), paused.called.notified())
        .await
        .unwrap();
    fixture
        .append(fixture.grant(LifecycleState::Disabled))
        .await;
    fixture.publish().await;
    paused.resume.notify_one();
    let (status, _, body) = pending.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_no_session(&body);
    assert_eq!(paused.calls.lock().unwrap().len(), 1);

    fixture.append(fixture.grant(LifecycleState::Active)).await;
    fixture.publish().await;
    let (status, _, renewed) = read(router).await;
    assert_eq!(status, StatusCode::OK);
    let (renewed_jwt, _) = r2_jwt(&renewed);
    assert!(first_jwt != renewed_jwt);
    assert_eq!(issuer.calls.lock().unwrap().len(), 2);

    let audit = fixture.audit.events();
    assert_eq!(
        audit.iter().map(|event| event.action).collect::<Vec<_>>(),
        [
            AuditAction::CredVendAllow,
            AuditAction::CredVendDeny,
            AuditAction::CredVendDeny,
            AuditAction::CredVendAllow
        ],
    );
    let sink = DurableAuditSink::new(fixture.storage.backend().clone());
    let scope = DecisionAuditScope::new(fixture.storage.scope());
    let mut records = Vec::new();
    for folder in ["attempts", "outcomes"] {
        let prefix = format!("decision-audit/v1/{folder}/");
        let objects = fixture.storage.list(&prefix).await.unwrap();
        assert_eq!(objects.len(), 3);
        for object in objects {
            let key = object.as_str();
            if folder == "attempts" {
                let id = key
                    .strip_prefix(&prefix)
                    .unwrap()
                    .strip_suffix(".json")
                    .unwrap();
                let attempt = sink.load_attempt(&scope, id).await.unwrap();
                assert_eq!(
                    attempt.fields().securable,
                    format!("TABLE:{}", fixture.binding.table_id)
                );
                assert_eq!(
                    sink.attempt_outcome(&attempt).await.unwrap(),
                    Some(DecisionAuditOutcome::Committed)
                );
            }
            records
                .push(String::from_utf8(fixture.storage.get(key).await.unwrap().to_vec()).unwrap());
        }
    }
    records.push(format!("{audit:?}"));
    let first_token = first["aws_temp_credentials"]["session_token"]
        .as_str()
        .unwrap();
    for sensitive in [R2_SECRET, R2_KEY_ID, &first_jwt, &renewed_jwt, first_token] {
        assert!(records.iter().all(|record| !record.contains(sensitive)));
    }
}

#[tokio::test]
async fn r2_audit_attempt_and_outcome_failures_withhold_credentials() {
    for on_outcome in [false, true] {
        let fixture = Fixture::r2(DIRECTORY, "r2").await;
        let issuer = Issuer::r2(&fixture.binding, false);
        let audit = Arc::new(AuditWrites {
            storage: fixture.storage.backend().clone(),
            fail: true,
            on_outcome,
            entered: Notify::new(),
            resume: Notify::new(),
        });
        let state = fixture
            .state(Some((fixture.binding.clone(), issuer.clone())))
            .with_durable_audit(Arc::new(DurableAuditSink::new(audit)));
        let (status, _, body) = request(
            unity_catalog_router(state),
            fixture.binding.table_id,
            "workspace",
            "READ",
            900,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"]["message"], "audit_unavailable");
        assert_no_session(&body);
        assert!(!body.to_string().contains("audit-backend-sentinel"));
        assert_eq!(issuer.calls.lock().unwrap().len(), usize::from(on_outcome));
        assert_eq!(
            fixture.audit.events().pop().unwrap().action,
            AuditAction::CredVendDeny
        );
    }
}

#[tokio::test]
async fn r2_same_named_table_in_another_schema_cannot_use_binding() {
    let fixture = Fixture::r2(DIRECTORY, "r2").await;
    fixture
        .writer
        .create_schema("analytics", "other", None, WriteOptions::default())
        .await
        .unwrap();
    let other = fixture
        .writer
        .register_table_in_schema(
            "analytics",
            "other",
            RegisterTableInSchemaRequest {
                name: "orders".into(),
                description: None,
                location: Some("s3://example-bucket/warehouse/other-orders/".into()),
                format: Some("delta".into()),
                table_type: Some("EXTERNAL".into()),
                properties: None,
                columns: vec![],
            },
            WriteOptions::default(),
        )
        .await
        .unwrap();
    fixture
        .append(MetastoreMutation::CatalogObjectUpserted(
            CatalogObjectRecord {
                object_id: other.id.clone(),
                object_type: "TABLE".into(),
                qualified_name: "analytics.other.orders".into(),
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            },
        ))
        .await;
    let MetastoreMutation::GrantUpserted(mut grant) = fixture.grant(LifecycleState::Active) else {
        panic!("expected SELECT grant fixture");
    };
    grant.grant_id = "other-orders-select".into();
    grant.object_id = other.id.clone();
    fixture
        .append(MetastoreMutation::GrantUpserted(grant))
        .await;
    fixture.publish().await;

    let issuer = Issuer::r2(&fixture.binding, false);
    let (status, _, body) = request(
        fixture.router(Some((fixture.binding.clone(), issuer.clone()))),
        other.id,
        "workspace",
        "READ",
        900,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body["error"]["message"],
        "credential_scope_denied:s3_table_read_binding_mismatch"
    );
    assert_no_session(&body);
    assert!(issuer.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn r2_revoke_during_attempt_audit_records_failed_outcome_without_signing() {
    let fixture = Fixture::r2(DIRECTORY, "r2").await;
    let issuer = Issuer::r2(&fixture.binding, false);
    let audit = Arc::new(AuditWrites {
        storage: fixture.storage.backend().clone(),
        fail: false,
        on_outcome: false,
        entered: Notify::new(),
        resume: Notify::new(),
    });
    let state = fixture
        .state(Some((fixture.binding.clone(), issuer.clone())))
        .with_durable_audit(Arc::new(DurableAuditSink::new(audit.clone())));
    let pending = tokio::spawn(request(
        unity_catalog_router(state),
        fixture.binding.table_id,
        "workspace",
        "READ",
        900,
    ));
    tokio::time::timeout(Duration::from_secs(5), audit.entered.notified())
        .await
        .unwrap();
    fixture
        .append(fixture.grant(LifecycleState::Disabled))
        .await;
    fixture.publish().await;
    audit.resume.notify_one();
    let (status, _, body) = pending.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_no_session(&body);
    assert!(issuer.calls.lock().unwrap().is_empty());

    let outcomes = fixture
        .storage
        .list("decision-audit/v1/outcomes/")
        .await
        .unwrap();
    let [outcome] = outcomes.as_slice() else {
        panic!("expected one linked mint outcome");
    };
    let id = outcome
        .as_str()
        .strip_prefix("decision-audit/v1/outcomes/")
        .unwrap()
        .strip_suffix(".json")
        .unwrap();
    let sink = DurableAuditSink::new(fixture.storage.backend().clone());
    let attempt = sink
        .load_attempt(&DecisionAuditScope::new(fixture.storage.scope()), id)
        .await
        .unwrap();
    assert_eq!(
        attempt.fields().securable,
        format!("TABLE:{}", fixture.binding.table_id)
    );
    assert_eq!(
        sink.attempt_outcome(&attempt).await.unwrap(),
        Some(DecisionAuditOutcome::Failed)
    );
    assert_eq!(
        fixture.audit.events().pop().unwrap().action,
        AuditAction::CredVendDeny
    );
}
