//! Composes the existing admission checks with a fake recovery effect for one workspace.

use std::{ops::Range, sync::Arc, time::Duration};

use arco_catalog::{CatalogAuthority, StateScope};
use arco_core::audit::{
    DecisionAuditClass, DecisionAuditFields, DecisionAuditKind, DecisionAuditOutcome,
    DecisionAuditRecord, DecisionAuditScope, DecisionAuditSubmission,
};
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{AuthorityScope, ScopedStorage};
use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};
use axum::http::{HeaderMap, StatusCode};
use bytes::Bytes;

pub(super) mod http;

use super::authorize_operator;
use crate::config::{Config, ControlV1CatalogRootConfig, ControlV1CursorKeyConfig, Posture};
use crate::context::{RequestContext, request_context_from_headers};
use crate::error::ApiError;
use crate::server::AppState;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const OPERATOR_GROUP: &str = "group:control-store-operators";
const JWT_SECRET: &str = "synthetic-catalog-recovery-test-key";
const RESOURCE: &str = "catalog/reopen";
const FAKE_HEAD: &str = "test-recovery/HEAD";

#[derive(Default)]
struct AuditStorage {
    trace: TracingMemoryBackend,
    lose_attempt_ack: bool,
    lose_head_ack: bool,
    drop_head_before_apply: bool,
    claim_ack_gate: Option<Arc<PutGate>>,
    head_apply_gate: Option<Arc<PutGate>>,
    attempt_ack_gate: Option<Arc<PutGate>>,
}

#[derive(Default)]
struct PutGate {
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl StorageBackend for AuditStorage {
    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        let is_head = path.ends_with(arco_catalog::qualification_inline::HEAD);
        if is_head {
            if let Some(gate) = &self.head_apply_gate {
                gate.reached.notify_one();
                gate.release.notified().await;
            }
            if self.drop_head_before_apply {
                return Err(arco_core::Error::storage(
                    "HEAD acknowledgement lost before apply",
                ));
            }
        }
        let result = self.trace.put(path, data, precondition).await?;
        if path.contains("/test-recovery/approvals/")
            && matches!(result, WriteResult::Success { .. })
            && let Some(gate) = &self.claim_ack_gate
        {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        if path.contains("/decision-audit/v1/attempts/")
            && matches!(result, WriteResult::Success { .. })
        {
            // Fault injection runs after persistence and before the sink sees the acknowledgement.
            if self.lose_attempt_ack {
                return Err(arco_core::Error::storage(
                    "lost audit attempt acknowledgement",
                ));
            }
            if let Some(gate) = &self.attempt_ack_gate {
                gate.reached.notify_one();
                gate.release.notified().await;
            }
        }
        if self.lose_head_ack && is_head && matches!(result, WriteResult::Success { .. }) {
            return Err(arco_core::Error::storage("lost HEAD acknowledgement"));
        }
        Ok(result)
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.trace.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.trace.get_range(path, range).await
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let missing = || arco_core::Error::NotFound(path.to_owned());
        let before = self.trace.head(path).await?.ok_or_else(missing)?;
        let bytes = self
            .trace
            .get_range(path, 0..(max_bytes as u64 + 1))
            .await?;
        let after = self.trace.head(path).await?.ok_or_else(missing)?;
        // The tracing store advances its local version on every PUT to this object.
        if before.version != after.version
            || bytes.len() > max_bytes
            || before.size != bytes.len() as u64
        {
            return Err(arco_core::Error::storage("could not pin a bounded HEAD"));
        }
        Ok((bytes, before))
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.trace.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.trace.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.trace.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.trace.signed_url(path, expiry).await
    }
}

fn config() -> Config {
    let mut config = Config {
        posture: Posture::Private,
        debug: false,
        control_store_operator_group: Some(OPERATOR_GROUP.into()),
        catalog_control_v1_root: Some(ControlV1CatalogRootConfig {
            tenant_id: TENANT.into(),
            workspace_id: WORKSPACE.into(),
        }),
        catalog_control_v1_cursor_key: Some(ControlV1CursorKeyConfig::new(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )),
        ..Config::default()
    };
    config.jwt.hs256_secret = Some(JWT_SECRET.into());
    config
}

async fn fixture(lose_attempt_ack: bool) -> (AppState, TracingMemoryBackend, String) {
    let config = config();
    let bindings = Arc::new(
        config
            .catalog_authority_bindings()
            .expect("exact root binding"),
    );
    let trace = TracingMemoryBackend::new();
    let storage = Arc::new(AuditStorage {
        trace: trace.clone(),
        lose_attempt_ack,
        ..AuditStorage::default()
    });
    let seed = ScopedStorage::new(storage.clone(), TENANT, WORKSPACE).expect("fixture scope");
    let WriteResult::Success { version } = seed
        .put_raw(
            FAKE_HEAD,
            Bytes::from_static(b"fenced"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .expect("seed fake HEAD")
    else {
        panic!("fixture HEAD must start empty");
    };
    trace.clear_operations();
    let state = AppState::new(config, storage).with_catalog_authority_bindings(bindings);
    (state, trace, version)
}

fn bearer(workspace: &str, group: &str) -> String {
    bearer_for(workspace, group, "recovery-operator")
}

fn bearer_for(workspace: &str, group: &str, principal: &str) -> String {
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &serde_json::json!({
            "tenant": TENANT, "workspace": workspace, "sub": principal,
            "groups": [group],
            "exp": (chrono::Utc::now() + chrono::Duration::hours(1)).timestamp(),
        }),
        &jsonwebtoken::EncodingKey::from_secret(JWT_SECRET.as_bytes()),
    )
    .expect("sign synthetic JWT");
    format!("Bearer {token}")
}

fn verified_context(state: &AppState, workspace: &str, group: &str) -> RequestContext {
    let mut headers = HeaderMap::new();
    headers.insert(
        "Authorization",
        bearer(workspace, group).parse().expect("bearer header"),
    );
    headers.insert("x-request-id", "test-reopen".parse().expect("request ID"));
    headers.insert(
        "x-workspace-id",
        WORKSPACE.parse().expect("workspace header"),
    );
    headers.insert("x-groups", OPERATOR_GROUP.parse().expect("group header"));
    request_context_from_headers(&headers, state).expect("verify synthetic JWT")
}

async fn exercise_reopen(
    state: &AppState,
    ctx: &RequestContext,
    version: &str,
) -> Result<DecisionAuditRecord, ApiError> {
    authorize_operator(state, ctx, RESOURCE)?;
    let storage = ctx.scoped_storage(state.storage_backend()?)?;
    let _authority = CatalogAuthority::control_v1_bound(
        storage.clone(),
        StateScope::new(&ctx.tenant, &ctx.workspace, "catalog"),
        &state.catalog_authority_bindings(),
    )?;
    let scope = AuthorityScope::workspace(&ctx.tenant, &ctx.workspace)?;
    let attempt = DecisionAuditRecord::new(
        DecisionAuditKind::Attempt,
        DecisionAuditFields {
            scope: DecisionAuditScope::new(&scope),
            request_id: ctx.request_id.clone(),
            principal: ctx.user_id.clone().expect("verified JWT subject"),
            securable: "catalog".into(),
            privilege: "recovery".into(),
            reason: "test recovery".into(),
            allow_via: Some(crate::audit::REASON_OPERATOR_GROUP.into()),
            watermark: version.into(),
            identity_cut: None,
            operation: RESOURCE.into(),
        },
    );
    let sink = state.durable_audit();
    assert_eq!(
        sink.submit(DecisionAuditClass::A, &attempt).await?,
        DecisionAuditSubmission::Accepted
    );
    assert!(matches!(
        storage
            .put_raw(
                FAKE_HEAD,
                Bytes::from_static(b"ready"),
                WritePrecondition::MatchesVersion(version.into())
            )
            .await?,
        WriteResult::Success { .. }
    ));
    assert!(
        sink.record_outcome(&attempt, DecisionAuditOutcome::Committed)
            .await?
    );
    Ok(attempt)
}

fn puts(trace: &TracingMemoryBackend) -> Vec<(String, WritePrecondition)> {
    trace
        .operations()
        .into_iter()
        .filter_map(|op| match op {
            StorageOp::Put {
                path, precondition, ..
            } => Some((path, precondition)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn reopen_refuses_wrong_verified_group_and_workspace_without_writes() {
    let (state, trace, version) = fixture(false).await;
    for (workspace, group, status, reason) in [
        (
            WORKSPACE,
            "ordinary",
            StatusCode::FORBIDDEN,
            "require operator authority",
        ),
        (
            "other",
            OPERATOR_GROUP,
            StatusCode::BAD_REQUEST,
            "control catalog authority requires an exact control/v1 root binding",
        ),
    ] {
        let ctx = verified_context(&state, workspace, group);
        assert_eq!(ctx.workspace, workspace);
        assert_eq!(ctx.groups, [group]);
        let error = exercise_reopen(&state, &ctx, &version)
            .await
            .expect_err("denied recovery");
        assert_eq!(error.status(), status);
        assert!(error.message().contains(reason), "wrong refusal: {error:?}");
        assert!(
            puts(&trace).is_empty(),
            "refusal issued an audit or authority PUT"
        );
    }
}

#[tokio::test]
async fn reopen_with_lost_audit_acknowledgement_issues_no_authority_write() {
    let (state, trace, version) = fixture(true).await;
    let ctx = verified_context(&state, WORKSPACE, OPERATOR_GROUP);
    let error = exercise_reopen(&state, &ctx, &version)
        .await
        .expect_err("unacknowledged audit");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error.code(), "audit_unavailable");
    let scope = AuthorityScope::workspace(TENANT, WORKSPACE).expect("fixture scope");
    let writes = puts(&trace);
    let [(path, WritePrecondition::DoesNotExist)] = writes.as_slice() else {
        panic!("expected only an audit attempt PUT: {writes:?}");
    };
    let prefix = format!("{}/decision-audit/v1/attempts/", scope.prefix());
    let id = path
        .strip_prefix(&prefix)
        .and_then(|name| name.strip_suffix(".json"))
        .expect("scoped attempt path");
    let sink = state.durable_audit();
    let attempt = sink
        .load_attempt(&DecisionAuditScope::new(&scope), id)
        .await
        .expect("read persisted attempt");
    assert_eq!(
        sink.attempt_outcome(&attempt).await.expect("read outcome"),
        None
    );
}

#[tokio::test]
async fn reopen_acknowledges_audit_before_one_same_scope_cas_and_links_outcome() {
    let (state, trace, version) = fixture(false).await;
    let ctx = verified_context(&state, WORKSPACE, OPERATOR_GROUP);
    let attempt = exercise_reopen(&state, &ctx, &version)
        .await
        .expect("admitted recovery");
    let scope = AuthorityScope::workspace(TENANT, WORKSPACE).expect("fixture scope");
    let prefix = scope.prefix();
    let sink = state.durable_audit();
    let stored = sink
        .load_attempt(&DecisionAuditScope::new(&scope), attempt.id())
        .await
        .expect("read acknowledged attempt");
    assert_eq!(stored.fields().principal, "recovery-operator");
    assert_eq!(stored.fields().request_id, "test-reopen");
    assert_eq!(
        sink.attempt_outcome(&stored)
            .await
            .expect("read linked outcome"),
        Some(DecisionAuditOutcome::Committed)
    );
    let writes = puts(&trace);
    assert!(
        matches!(writes.as_slice(), [
        (audit, WritePrecondition::DoesNotExist),
        (head, WritePrecondition::MatchesVersion(expected)),
        (outcome, WritePrecondition::DoesNotExist),
    ] if audit == &format!("{prefix}/decision-audit/v1/attempts/{}.json", attempt.id())
        && head == &format!("{prefix}/{FAKE_HEAD}") && expected == &version
        && outcome == &format!("{prefix}/decision-audit/v1/outcomes/{}.json", attempt.id())),
        "unexpected write trace: {writes:?}"
    );
}
