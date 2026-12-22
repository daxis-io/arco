#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use arco_api::config::{ControlV1CatalogRootConfig, ControlV1CursorKeyConfig};
use arco_catalog::authz::decision::IdentityBinding;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::manifest::compute_manifest_hash;
use arco_catalog::metastore::events::MetastoreEvent;
use arco_catalog::metastore::ledger::MetastoreLedgerWatermark;
use arco_catalog::metastore::ledger::bootstrap::{BOOTSTRAP_RECEIPT_PATH, BootstrapSpec};
use arco_catalog::metastore::ledger::protocol::{
    LEDGER_PROTOCOL_ACTIVATION_PATH, LedgerDrainAttestation, activate_ledger_protocol,
    retire_ledger_protocol,
};
use arco_catalog::metastore::slot_intent::{MetastoreSlotIntentV1, metastore_slot_intent_path};
use arco_core::Redacted;
use arco_core::storage::{
    MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition, WriteResult,
};
use async_trait::async_trait;
use axum::Router;
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;

const TENANT: &str = "tenant-a";
const WORKSPACE: &str = "alpha";
const REGISTRY: &str = "example-registry";
const CATALOG: &str = "example-catalog";
const ISSUER: &str = "private-issuer";
const PROBE_PREFIX: &str = "tenant=tenant-a/workspace=alpha/decision-audit/v1/probes/";
const PENDING: &str = "ledger/metastore-latest/pending.json";
const RECEIPT: &str = "tenant=tenant-a/workspace=alpha/admin/metastore-bootstrap/initial.json";
const HEAD: &str = "tenant=tenant-a/workspace=alpha/ledger/metastore-latest/watermark.json";

#[derive(Default)]
enum Probe {
    #[default]
    Healthy,
    WrongBytes,
    Rewrite(&'static str),
    MoveDeployment(Arc<AtomicU64>),
}

#[derive(Default)]
struct Catalog {
    store: MemoryBackend,
    probe: Probe,
    // During assessment record every attempted write, including writes that fail.
    writes: Mutex<Option<Vec<(&'static str, String)>>>,
}

impl Catalog {
    fn trace(&self, op: &'static str, path: &str) {
        if let Some(writes) = self.writes.lock().unwrap().as_mut() {
            assert!(path.starts_with(PROBE_PREFIX), "{op} {path}");
            writes.push((op, path.into()));
        }
    }
}

#[async_trait]
impl StorageBackend for Catalog {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        if path.starts_with(PROBE_PREFIX) && matches!(self.probe, Probe::WrongBytes) {
            return Ok(Bytes::from_static(b"wrong probe bytes"));
        }
        self.store.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.store.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.trace("put", path);
        if path.starts_with(PROBE_PREFIX) {
            assert!(matches!(precondition, WritePrecondition::DoesNotExist));
        }
        self.store.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.trace("delete", path);
        if path.starts_with(PROBE_PREFIX) {
            match &self.probe {
                Probe::Rewrite(key) => {
                    let data = self.store.get(key).await?;
                    self.store.put(key, data, WritePrecondition::None).await?;
                }
                Probe::MoveDeployment(generation) => {
                    generation.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
        }
        self.store.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.store.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.store.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.store.signed_url(path, expiry).await
    }
}

struct Deployment {
    approved: ReviewedDeployment,
    registry: GcsStorageBackend,
    catalog: GcsStorageBackend,
    expected: ExpectedGeneration,
    revision: Arc<AtomicU64>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Deployment {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Deployment {
    async fn start(state: &str) -> Result<Self> {
        let mut fixture: Value =
            serde_json::from_str(include_str!("../authz_deployment/synthetic-v3.json"))?;
        let approved = ReviewedDeployment::from_reviewed_projection(&serde_json::to_vec(
            &fixture["projection"],
        )?)?;
        fixture["current"]["state"] = json!(state);
        let expected = ExpectedGeneration {
            attempt_id: Uuid::parse_str("12345678-1234-4321-8765-1234567890ab")?,
            generation: Uuid::parse_str("11111111-1111-4111-8111-111111111111")?,
        };
        let revision = Arc::new(AtomicU64::new(42));
        let counter = revision.clone();
        let app = Router::new().fallback(move |method: Method, uri: Uri| {
            let fixture = fixture.clone();
            let revision = counter.load(Ordering::SeqCst);
            async move {
                assert_eq!(method, Method::GET);
                let path = object_store::path::Path::from_url_path(uri.path()).unwrap();
                let (value, generation) = match path.as_ref() {
                    "example-registry/admin/authz-deployment/current.json" => (&fixture["current"], revision),
                    "example-registry/tenant=tenant-a/workspace=alpha/admin/catalog-storage-allocation.json" => (&fixture["allocation"], 41),
                    "example-catalog/tenant=tenant-a/workspace=alpha/manifests/storage-identity.json" => (&fixture["claim"], 40),
                    _ => return StatusCode::NOT_FOUND.into_response(),
                };
                Response::builder()
                    .header("etag", "\"fixture\"")
                    .header("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                    .header("x-goog-generation", generation)
                    .body(value.to_string().into())
                    .unwrap()
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        Ok(Self {
            approved,
            registry: GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?,
            catalog: GcsStorageBackend::for_loopback_tests(CATALOG, addr)?,
            expected,
            revision,
            server: tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
        })
    }
}

struct Fixture {
    backend: Arc<Catalog>,
    storage: ScopedStorage,
    config: Config,
    allocation_id: Uuid,
    activation: LedgerProtocolActivationV1,
}

impl Fixture {
    async fn new(probe: Probe) -> Result<Self> {
        Self::with_binding(probe, Some(IdentityBinding::new(ISSUER, "sub"))).await
    }

    async fn with_binding(probe: Probe, binding: Option<IdentityBinding>) -> Result<Self> {
        let backend = Arc::new(Catalog {
            probe,
            ..Catalog::default()
        });
        let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
        let activation = activate_ledger_protocol(
            &storage,
            LedgerDrainAttestation {
                attested_by: "private-attestor".into(),
                deployment_id: "private-deployment".into(),
                statement: "private-drain".into(),
                attested_at_ms: 1,
            },
        )
        .await?;
        MetastoreLedger::new(storage.clone())?
            .bootstrap_metastore(
                &BootstrapSpec {
                    principal: "private-admin".into(),
                    break_glass: Vec::new(),
                    probe_principals: Vec::new(),
                    starter_grants: Vec::new(),
                    identity_cut: None,
                    binding,
                },
                "private-operator",
                false,
            )
            .await?;
        let mut config = Config {
            debug: false,
            ..Config::default()
        };
        config.storage.bucket = Some("gs://example-catalog".into());
        config.jwt.issuer = Some(ISSUER.into());
        config.jwt.audience = Some("private-audience".into());
        config.jwt.hs256_secret = Some(Redacted::new("private-test-key".into()));
        Ok(Self {
            backend,
            storage,
            config,
            allocation_id: Uuid::parse_str("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb")?,
            activation,
        })
    }

    async fn assess(&self, deployment: &Deployment) -> Result<Eligibility> {
        *self.backend.writes.lock().unwrap() = Some(Vec::new());
        assess_with(
            &self.config,
            self.storage.clone(),
            &TrustedActivation {
                record: &self.activation,
                allocation_id: self.allocation_id,
                deployment: deployment.expected,
            },
            async || {
                deployment
                    .approved
                    .verify(
                        self.storage.scope(),
                        deployment.expected,
                        &deployment.registry,
                        &deployment.catalog,
                    )
                    .await
            },
        )
        .await
    }

    fn writes(&self) -> Vec<(&'static str, String)> {
        self.backend.writes.lock().unwrap().clone().unwrap()
    }

    async fn receipt(&self) -> Result<Value> {
        Ok(serde_json::from_slice(
            &self.storage.get_raw(BOOTSTRAP_RECEIPT_PATH).await?,
        )?)
    }

    async fn first_bootstrap_event(&self) -> Result<MetastoreEvent> {
        Ok(serde_json::from_str(
            self.receipt().await?["batch"]["events"][0]
                .as_str()
                .unwrap(),
        )?)
    }

    async fn put(&self, path: &str, data: &(impl Serialize + Sync)) -> Result<()> {
        let result = self
            .storage
            .put_raw(
                path,
                serde_json::to_vec(data)?.into(),
                WritePrecondition::None,
            )
            .await?;
        assert!(matches!(result, WriteResult::Success { .. }));
        Ok(())
    }
}

#[tokio::test]
async fn reports_pre_marker_evidence_with_only_a_probe_write_and_delete() -> Result<()> {
    let fixture = Fixture::new(Probe::Healthy).await?;
    let deployment = Deployment::start("steady").await?;
    let started_at_ms = chrono::Utc::now().timestamp_millis();
    let report = fixture.assess(&deployment).await?;
    let observed = serde_json::to_value(&report)?;
    assert_eq!(observed["authority"], "none");
    assert!(
        (started_at_ms..=chrono::Utc::now().timestamp_millis())
            .contains(&observed["observed_at_ms"].as_i64().unwrap())
    );
    assert!(report.eligible && report.scope.is(fixture.storage.scope()));
    assert_eq!(report.activation_id, fixture.activation.activation_id);
    let receipt = fixture.receipt().await?;
    assert_eq!(report.receipt_id, receipt["id"]);
    assert_eq!(receipt["phase"], "committed");
    assert_eq!(receipt["bound"], false);
    assert_eq!(
        receipt["spec"]["binding"],
        json!({"issuer": ISSUER, "principal_claim": "sub"})
    );
    let verified = deployment
        .approved
        .verify(
            fixture.storage.scope(),
            deployment.expected,
            &deployment.registry,
            &deployment.catalog,
        )
        .await?;
    assert_eq!(
        format!("sha256:{}", report.registry_revision_sha256),
        compute_manifest_hash(verified.registry_version().as_str().as_bytes())
    );
    assert_eq!(report.deployment_attempt, deployment.expected.attempt_id);
    assert_eq!(report.deployment_generation, deployment.expected.generation);
    let head = MetastoreLedger::new(fixture.storage.clone())?
        .inspect_head()
        .await?
        .watermark
        .unwrap();
    assert_eq!(report.watermark.sequence, head.sequence);
    assert_eq!(
        format!("sha256:{}", report.watermark.event_id_sha256),
        compute_manifest_hash(head.event_id.as_bytes())
    );
    let output = serde_json::to_string(&report)?;
    assert!(!output.contains("private-"));
    for digest in [
        &report.registry_revision_sha256,
        &report.watermark.event_id_sha256,
    ] {
        assert_eq!(digest.len(), 64);
        assert!(
            digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
    }
    let writes = fixture.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0].0, "put");
    assert_eq!(writes[1], ("delete", writes[0].1.clone()));
    assert!(fixture.backend.head(&writes[0].1).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn refuses_untrusted_or_changed_activation_and_identity() -> Result<()> {
    let mut deployment = Deployment::start("steady").await?;
    let fixture = Fixture::new(Probe::Healthy).await?;
    let known_generation = deployment.expected.generation;
    deployment.expected.generation = Uuid::nil();
    assert_eq!(
        fixture.assess(&deployment).await.unwrap_err().to_string(),
        "cutover_deployment_unproven"
    );
    assert!(fixture.writes().is_empty());
    deployment.expected.generation = known_generation;

    let transitioning = Deployment::start("transitioning").await?;
    assert!(fixture.assess(&transitioning).await.is_err());
    assert!(fixture.writes().is_empty());

    for case in [
        "retired",
        "missing",
        "different",
        "wrong_scope",
        "wrong_allocation",
        "debug",
        "identity",
        "control_v1",
        "wrong_bucket",
        "marker",
    ] {
        let mut fixture = Fixture::new(Probe::Healthy).await?;
        match case {
            "retired" => {
                retire_ledger_protocol(
                    &fixture.storage,
                    &fixture.activation.activation_id,
                    "test",
                    "test",
                )
                .await?;
            }
            "missing" => {
                fixture
                    .storage
                    .delete(LEDGER_PROTOCOL_ACTIVATION_PATH)
                    .await?;
            }
            "different" => fixture.activation.deployment_id = "stale".into(),
            "wrong_scope" => {
                fixture.activation.scope =
                    BoundScope::from_authority_scope(&AuthorityScope::workspace(TENANT, "beta")?)?;
            }
            "wrong_allocation" => fixture.allocation_id = Uuid::nil(),
            "debug" => fixture.config.debug = true,
            "identity" => fixture.config.jwt.audience = None,
            "wrong_bucket" => fixture.config.storage.bucket = Some("gs://other-catalog".into()),
            "marker" => {
                let marker = FormatCapabilityMarkerV1::new(
                    fixture.storage.scope(),
                    MarkerAttestation {
                        attested_by: "fixture".into(),
                        drain_attestation: "fixture".into(),
                        attested_at_ms: 1,
                    },
                )?;
                fixture.put(FORMAT_MARKER_PATH, &marker).await?;
            }
            "control_v1" => {
                fixture.config.catalog_control_v1_root = Some(ControlV1CatalogRootConfig {
                    tenant_id: TENANT.into(),
                    workspace_id: WORKSPACE.into(),
                });
                fixture.config.catalog_control_v1_cursor_key = Some(ControlV1CursorKeyConfig::new(
                    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                ));
            }
            _ => unreachable!(),
        }
        assert!(fixture.assess(&deployment).await.is_err(), "{case}");
        assert!(fixture.writes().is_empty(), "{case}");
    }
    Ok(())
}

#[tokio::test]
async fn refuses_missing_mismatched_or_incomplete_bootstrap() -> Result<()> {
    let deployment = Deployment::start("steady").await?;
    let missing = Fixture::new(Probe::Healthy).await?;
    missing.storage.delete(BOOTSTRAP_RECEIPT_PATH).await?;
    assert_eq!(
        missing.assess(&deployment).await.unwrap_err().to_string(),
        "cutover_bootstrap_receipt_missing"
    );
    assert!(missing.writes().is_empty());
    for (field, value, code) in [
        (
            "activation_id",
            json!("stale"),
            "bootstrap_receipt_mismatch",
        ),
        (
            "deployment_id",
            json!("stale"),
            "bootstrap_receipt_mismatch",
        ),
        (
            "scope",
            serde_json::to_value(BoundScope::from_authority_scope(
                &AuthorityScope::workspace(TENANT, "beta")?,
            )?)?,
            "bootstrap_receipt_mismatch",
        ),
        (
            "phase",
            json!("events_committed"),
            "cutover_bootstrap_receipt_incomplete",
        ),
        (
            "attempt",
            json!("no-audit-attempt"),
            "cutover_ledger_or_bootstrap_unproven",
        ),
        (
            "batch",
            json!({ "events": [], "applied": 1 }),
            "cutover_ledger_or_bootstrap_unproven",
        ),
    ] {
        let fixture = Fixture::new(Probe::Healthy).await?;
        let mut receipt = fixture.receipt().await?;
        receipt[field] = value;
        fixture.put(BOOTSTRAP_RECEIPT_PATH, &receipt).await?;
        assert_eq!(
            fixture.assess(&deployment).await.unwrap_err().to_string(),
            code,
            "{field}"
        );
        assert!(fixture.writes().is_empty(), "{field}");
    }
    let fixture = Fixture::new(Probe::Healthy).await?;
    let event = fixture.first_bootstrap_event().await?;
    fixture
        .put(
            &format!("ledger/metastore/{}.json", event.event_id),
            &json!({}),
        )
        .await?;
    assert!(fixture.assess(&deployment).await.is_err());
    assert!(fixture.writes().is_empty());
    Ok(())
}

#[tokio::test]
async fn refuses_committed_bootstraps_without_the_configured_identity() -> Result<()> {
    let deployment = Deployment::start("steady").await?;
    for (binding, code) in [
        (None, "cutover_bootstrap_identity_missing"),
        (
            Some(IdentityBinding::new("another-issuer", "sub")),
            "cutover_bootstrap_identity_mismatch",
        ),
    ] {
        let fixture = Fixture::with_binding(Probe::Healthy, binding.clone()).await?;
        let receipt = fixture.receipt().await?;
        assert_eq!(receipt["phase"], "committed");
        assert_eq!(receipt["spec"]["binding"], serde_json::to_value(binding)?);
        assert_eq!(
            fixture.assess(&deployment).await.unwrap_err().to_string(),
            code
        );
        assert!(fixture.writes().is_empty());
        assert_eq!(fixture.receipt().await?, receipt);
    }
    Ok(())
}

#[tokio::test]
async fn refuses_committed_receipt_with_present_attempt_and_missing_outcome() -> Result<()> {
    let deployment = Deployment::start("steady").await?;
    let fixture = Fixture::new(Probe::Healthy).await?;
    let receipt = fixture.receipt().await?;
    assert_eq!(receipt["phase"], "committed");
    let attempt_id = receipt["attempt"].as_str().unwrap();
    let sink = DurableAuditSink::new(fixture.backend.clone());
    let attempt = sink
        .load_attempt(
            &DecisionAuditScope::new(fixture.storage.scope()),
            attempt_id,
        )
        .await?;
    assert!(sink.attempt_outcome(&attempt).await?.is_some());
    fixture
        .storage
        .delete(&format!("decision-audit/v1/outcomes/{attempt_id}.json"))
        .await?;
    assert!(sink.attempt_outcome(&attempt).await?.is_none());
    assert_eq!(
        fixture.assess(&deployment).await.unwrap_err().to_string(),
        "cutover_bootstrap_audit_incomplete"
    );
    assert!(fixture.writes().is_empty());
    assert_eq!(fixture.receipt().await?, receipt);
    assert!(sink.attempt_outcome(&attempt).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn older_pending_pointer_must_match_its_committed_reservation() -> Result<()> {
    let deployment = Deployment::start("steady").await?;
    for agrees in [true, false] {
        let fixture = Fixture::new(Probe::Healthy).await?;
        let event = fixture.first_bootstrap_event().await?;
        let ledger = MetastoreLedger::new(fixture.storage.clone())?;
        assert!(ledger.inspect_head().await?.watermark.unwrap().sequence > event.sequence);
        let event_id = if agrees {
            event.event_id
        } else {
            "other-event".into()
        };
        fixture
            .put(
                PENDING,
                &MetastoreLedgerWatermark {
                    sequence: event.sequence,
                    event_id,
                },
            )
            .await?;
        let result = fixture.assess(&deployment).await;
        if agrees {
            assert!(result?.eligible);
        } else {
            assert_eq!(result.unwrap_err().to_string(), "cutover_head_unsettled");
            assert!(fixture.writes().is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn refuses_a_next_slot_intent_or_unsettled_head() -> Result<()> {
    let deployment = Deployment::start("steady").await?;
    for intent_only in [true, false] {
        let fixture = Fixture::new(Probe::Healthy).await?;
        let head = MetastoreLedger::new(fixture.storage.clone())?
            .inspect_head()
            .await?
            .watermark
            .unwrap();
        let mut event = fixture.first_bootstrap_event().await?;
        if intent_only {
            fixture
                .put(
                    PENDING,
                    &MetastoreLedgerWatermark {
                        sequence: event.sequence,
                        event_id: event.event_id.clone(),
                    },
                )
                .await?;
        }
        event.sequence = head.sequence + 1;
        event.event_id = ulid::Ulid::new().to_string();
        if intent_only {
            let intent = MetastoreSlotIntentV1::new(
                fixture.storage.scope(),
                &event,
                serde_json::to_string(&event)?,
            )?;
            fixture
                .put(&metastore_slot_intent_path(event.sequence), &intent)
                .await?;
        } else {
            fixture
                .put(
                    PENDING,
                    &MetastoreLedgerWatermark {
                        event_id: event.event_id,
                        sequence: event.sequence,
                    },
                )
                .await?;
        }
        assert_eq!(
            fixture.assess(&deployment).await.unwrap_err().to_string(),
            "cutover_head_unsettled"
        );
        assert!(fixture.writes().is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn refuses_probe_failure_and_evidence_rewritten_during_probe() -> Result<()> {
    let deployment = Deployment::start("steady").await?;
    for (probe, error, writes) in [
        (Probe::WrongBytes, "cutover_audit_probe_failed", 1),
        (Probe::Rewrite(RECEIPT), "cutover_evidence_changed", 2),
        (Probe::Rewrite(HEAD), "cutover_evidence_changed", 2),
        (
            Probe::MoveDeployment(deployment.revision.clone()),
            "cutover_evidence_changed",
            2,
        ),
    ] {
        let fixture = Fixture::new(probe).await?;
        assert_eq!(
            fixture.assess(&deployment).await.unwrap_err().to_string(),
            error
        );
        let trace = fixture.writes();
        assert_eq!(trace.len(), writes);
        assert_eq!(
            fixture.backend.head(&trace[0].1).await?.is_some(),
            writes == 1
        );
    }
    Ok(())
}
