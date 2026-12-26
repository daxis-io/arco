use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;

const REGISTRY: &str = "example-registry";
const CATALOG: &str = "example-catalog";
const ALLOCATION: &str = "tenant=tenant-a/workspace=alpha/admin/catalog-storage-allocation.json";
const ACTIVATION: &str =
    "tenant=tenant-a/workspace=alpha/ledger/metastore-latest/protocol-activation.json";
const CLAIM: &str = "tenant=tenant-a/workspace=alpha/manifests/storage-identity.json";

#[derive(Clone, Deserialize)]
struct Fixture {
    projection: Value,
    current: Value,
    allocation: Value,
    claim: Value,
}

impl Fixture {
    fn new() -> Result<Self> {
        // Synthetic data validated and hashed by the v3 producer.
        Ok(serde_json::from_str(include_str!("synthetic-v3.json"))?)
    }

    fn reviewed(&self) -> Result<ReviewedDeployment> {
        ReviewedDeployment::from_reviewed_projection(&serde_json::to_vec(&self.projection)?)
    }
}

fn expected() -> Result<ExpectedGeneration> {
    Ok(ExpectedGeneration {
        attempt_id: Uuid::parse_str("12345678-1234-4321-8765-1234567890ab")?,
        generation: Uuid::parse_str("11111111-1111-4111-8111-111111111111")?,
    })
}

struct Registry {
    fixture: Fixture,
    generation: Option<String>,
    duplicate_key_at: Option<&'static str>,
    pretty_current: bool,
    raw_current: Option<String>,
    ledger: Option<(Bytes, String)>,
    next_put: Option<PutReply>,
    pending: Option<Request>,
}

#[derive(Clone, Copy)]
enum PutReply {
    Acknowledge,
    LoseAfterApply,
    LoseBeforeApply,
    LoseAndDefer,
    ReplaceHoldBeforeApply,
}

impl Registry {
    fn reply(&self, bucket: &str, key: &str) -> Response {
        if (bucket, key) == (CATALOG, ACTIVATION) {
            return self.ledger.as_ref().map_or_else(
                || StatusCode::NOT_FOUND.into_response(),
                |(bytes, generation)| {
                    (
                        [
                            ("etag", "\"constant\""),
                            ("x-goog-generation", generation),
                            ("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
                        ],
                        bytes.clone(),
                    )
                        .into_response()
                },
            );
        }
        let (value, generation) = match (bucket, key) {
            (REGISTRY, CURRENT) => (&self.fixture.current, self.generation.as_deref()),
            (REGISTRY, ALLOCATION) => (&self.fixture.allocation, Some("41")),
            (CATALOG, CLAIM) => (&self.fixture.claim, Some("40")),
            _ => return StatusCode::NOT_FOUND.into_response(),
        };
        if value.is_null() {
            return StatusCode::NOT_FOUND.into_response();
        }
        let mut body = if key == CURRENT && self.pretty_current {
            format!(" {value}")
        } else {
            value.to_string()
        };
        if self.duplicate_key_at == Some(key) {
            if key == CURRENT {
                body.insert_str(1, r#""state":"steady","#);
            } else {
                body = body.replacen(
                    r#""adopt_existing":true"#,
                    r#""adopt_existing":true,"adopt_existing":true"#,
                    1,
                );
            }
        }
        if key == CURRENT
            && let Some(raw) = &self.raw_current
        {
            body.clone_from(raw);
        }
        let mut response = Response::builder()
            .header("etag", "\"constant\"")
            .header("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT");
        if let Some(generation) = generation {
            response = response.header("x-goog-generation", generation);
        }
        response
            .body(body.into())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }

    fn replace_current(
        &mut self,
        expected: Option<&str>,
        body: &[u8],
        reply: PutReply,
    ) -> Response {
        let Some(generation) = self
            .generation
            .as_deref()
            .filter(|value| Some(*value) == expected)
        else {
            return StatusCode::PRECONDITION_FAILED.into_response();
        };
        let (Ok(generation), Ok(record)) =
            (generation.parse::<u64>(), serde_json::from_slice(body))
        else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if matches!(reply, PutReply::LoseBeforeApply) {
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
        let generation = (generation + 1).to_string();
        self.fixture.current = record;
        self.raw_current = None;
        self.generation = Some(generation.clone());
        if matches!(reply, PutReply::LoseAfterApply) {
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
        (
            [
                ("etag", "\"constant\"".to_owned()),
                ("x-goog-generation", generation),
            ],
            StatusCode::OK,
        )
            .into_response()
    }
    fn write(&mut self, request: &Request, reply: PutReply) -> Response {
        let expected = request.generation_match.as_deref();
        if (request.bucket.as_str(), request.key.as_str()) == (REGISTRY, CURRENT) {
            return self.replace_current(expected, &request.body, reply);
        }
        let current = self
            .ledger
            .as_ref()
            .map_or("0", |(_, generation)| generation);
        if expected != Some(current) {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        if matches!(reply, PutReply::LoseBeforeApply) {
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
        let Ok(number) = current.parse::<u64>() else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let generation = (number + 1).to_string();
        self.ledger = Some((request.body.clone(), generation.clone()));
        if matches!(reply, PutReply::LoseAfterApply) {
            return StatusCode::GATEWAY_TIMEOUT.into_response();
        }
        (
            [
                ("etag", "\"constant\"".to_owned()),
                ("x-goog-generation", generation),
            ],
            StatusCode::OK,
        )
            .into_response()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Request {
    method: Method,
    query: Option<String>,
    range: bool,
    bucket: String,
    key: String,
    generation_match: Option<String>,
    body: Bytes,
}

// Trace every request including unexpected methods, buckets, or keys.
async fn trace_registry<T>(
    registry: Registry,
    reply: PutReply,
    run: impl AsyncFnOnce(SocketAddr) -> Result<T>,
) -> Result<(Result<T>, Vec<Request>)> {
    trace_registry_controlled(registry, reply, async |addr, _state| run(addr).await).await
}

type RegistryState = Arc<Mutex<(Registry, Vec<Request>)>>;

async fn trace_registry_controlled<T>(
    registry: Registry,
    reply: PutReply,
    run: impl AsyncFnOnce(SocketAddr, RegistryState) -> Result<T>,
) -> Result<(Result<T>, Vec<Request>)> {
    let state = Arc::new(Mutex::new((registry, Vec::new())));
    let server_state = Arc::clone(&state);
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
            let state = Arc::clone(&server_state);
            async move {
                let decoded = object_store::path::Path::from_url_path(uri.path());
                let (bucket, key) = decoded
                    .as_ref()
                    .ok()
                    .and_then(|path| path.as_ref().split_once('/'))
                    .unwrap_or_else(|| ("", uri.path()));
                let Ok(mut state) = state.lock() else {
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                };
                let (registry, trace) = &mut *state;
                let generation_match = headers
                    .get("x-goog-if-generation-match")
                    .and_then(|v| v.to_str().ok());
                let request = Request {
                    method: method.clone(),
                    query: uri.query().map(str::to_owned),
                    range: headers.contains_key(header::RANGE),
                    bucket: bucket.to_owned(),
                    key: key.to_owned(),
                    generation_match: generation_match.map(str::to_owned),
                    body: body.clone(),
                };
                trace.push(request.clone());
                match method {
                    Method::PUT
                        if matches!((bucket, key), (REGISTRY, CURRENT) | (CATALOG, ACTIVATION)) =>
                    {
                        let reply = registry.next_put.take().unwrap_or(reply);
                        if matches!(reply, PutReply::LoseAndDefer) {
                            registry.pending = Some(request);
                            return StatusCode::GATEWAY_TIMEOUT.into_response();
                        }
                        if matches!(reply, PutReply::ReplaceHoldBeforeApply) {
                            registry.generation = Some("600".into());
                        }
                        registry.write(&request, reply)
                    }
                    Method::GET | Method::HEAD => registry.reply(bucket, key),
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                }
            }
        },
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        run(addr, Arc::clone(&state)),
    )
    .await;
    server.abort();
    let mut state = state
        .lock()
        .map_err(|_| anyhow::anyhow!("registry fixture poisoned"))?;
    Ok((result?, std::mem::take(&mut state.1)))
}

async fn with_registry<T>(
    registry: Registry,
    reads: usize,
    run: impl AsyncFnOnce(SocketAddr) -> Result<T>,
) -> Result<Result<T>> {
    let (result, trace) = trace_registry(registry, PutReply::Acknowledge, run).await?;
    let expected_requests: Vec<_> = [
        (REGISTRY, ALLOCATION),
        (CATALOG, CLAIM),
        (REGISTRY, CURRENT),
    ]
    .into_iter()
    .take(reads)
    .map(|(bucket, key)| Request {
        method: Method::GET,
        query: None,
        range: false,
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        generation_match: None,
        body: Bytes::new(),
    })
    .collect();
    assert_eq!(trace, expected_requests);
    Ok(result)
}

async fn verify(
    registry: Registry,
    approved: &ReviewedDeployment,
    scope: &AuthorityScope,
    expected: ExpectedGeneration,
    reads: usize,
) -> Result<Result<String>> {
    with_registry(registry, reads, async |addr| {
        let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
        let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
        approved
            .verify(scope, expected, &registry, &catalog)
            .await
            .map(|snapshot| snapshot.registry_version.token)
    })
    .await
}

#[tokio::test]
async fn entrypoint_binds_real_gcs_token_to_exact_workspace() -> Result<()> {
    let fixture = Fixture::new()?;
    let approved = fixture.reviewed()?;
    let identity = fixture.current["identitySha256"]
        .as_str()
        .context("identity digest")?
        .to_owned();
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let expected = expected()?;
    with_registry(registry(fixture), 3, async |addr| {
        let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
        let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
        let verified = approved
            .verify(&scope, expected, &registry, &catalog)
            .await?;
        let observed = verified.registry_version();
        assert_eq!(observed.object(), (REGISTRY, CURRENT));
        assert_eq!(
            observed.as_str(),
            r#"{"e_tag":"\"constant\"","version":"42"}"#
        );
        assert_eq!(verified.identity_sha256(), identity);
        let allocation = verified.allocation();
        assert_eq!(allocation.tenant, scope.tenant_id());
        assert_eq!(Some(allocation.workspace.as_str()), scope.workspace_id());
        assert_eq!(allocation.storage_bucket, "gs://example-catalog");
        assert_eq!(
            allocation.operation_id,
            Uuid::parse_str("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb")?
        );
        assert_eq!(verified.deployment(), expected);
        Ok(())
    })
    .await??;
    Ok(())
}

// The production CAS can only construct its clients from explicit GCS keys.
async fn prepare_loopback_cas(
    approved: &ReviewedDeployment,
    scope: &AuthorityScope,
    expected: ExpectedGeneration,
    addr: SocketAddr,
) -> Result<RegistryCas> {
    RegistryCas::observe(
        approved,
        scope,
        expected,
        GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?,
        &GcsStorageBackend::for_loopback_tests(CATALOG, addr)?,
    )
    .await
}

#[tokio::test]
async fn registry_cas_refuses_untrusted_writer_config_and_wrong_bucket_before_io() -> Result<()> {
    let fixture = Fixture::new()?;
    let approved = fixture.reviewed()?;
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let expected = expected()?;
    for (field, value) in [
        ("gcs_base_url", json!("http://127.0.0.1:1")),
        ("gcs_base_url", json!("https://example.invalid")),
        ("disable_oauth", json!(true)),
        ("allow_invalid_certificates", json!(true)),
    ] {
        let key = json!({field: value}).to_string();
        let error = RegistryCas::prepare(&approved, &scope, expected, &key, "{}")
            .await
            .err()
            .context("CAS accepted an untrusted registry writer configuration")?;
        assert_eq!(error.to_string(), "construct reviewed registry client");
        let cause = error.source().context("missing GCS constructor error")?;
        assert!(
            cause
                .to_string()
                .contains("forbid endpoint overrides and insecure options"),
            "{error:#}"
        );
    }
    with_registry(registry(fixture), 0, async |addr| {
        for (registry_bucket, catalog_bucket, reason) in [
            (
                CATALOG,
                CATALOG,
                "registry client differs from the reviewed deployment binding",
            ),
            (
                REGISTRY,
                REGISTRY,
                "catalog client differs from the reviewed workspace binding",
            ),
        ] {
            let error = RegistryCas::observe(
                &approved,
                &scope,
                expected,
                GcsStorageBackend::for_loopback_tests(registry_bucket, addr)?,
                &GcsStorageBackend::for_loopback_tests(catalog_bucket, addr)?,
            )
            .await
            .err()
            .context("unbound client prepared a CAS")?;
            assert_eq!(error.to_string(), reason);
        }
        let wrong_scope = AuthorityScope::workspace("tenant-other", "alpha")?;
        let error = RegistryCas::prepare(&approved, &wrong_scope, expected, "{}", "{}")
            .await
            .err()
            .context("uncommissioned scope prepared a CAS")?;
        assert_eq!(
            error.to_string(),
            "workspace is absent from the reviewed deployment identity"
        );
        Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn registry_cas_refuses_invalid_or_crossed_snapshots_without_put() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let approved = Fixture::new()?.reviewed()?;
    let expected = expected()?;
    let crossed = ExpectedGeneration {
        generation: Uuid::parse_str("22222222-2222-4222-8222-222222222222")?,
        ..expected
    };
    for (pointer, value, reason) in [
        (
            "/version",
            json!(4),
            "unsupported deployment record version",
        ),
        ("/state", json!("activating"), "invalid deployment record"),
        ("/state", json!("transitioning"), "deployment is busy"),
        (
            "/identitySha256",
            json!("0".repeat(64)),
            "unreviewed deployment identity",
        ),
        (
            "/scopes/0/binding/scope/root/workspaceId",
            json!("beta"),
            "ambiguous or changed deployment scope bindings",
        ),
    ] {
        let mut fixture = Fixture::new()?;
        *fixture
            .current
            .pointer_mut(pointer)
            .context("fixture pointer")? = value;
        let error = with_registry(registry(fixture), 3, async |addr| {
            prepare_loopback_cas(&approved, &scope, expected, addr).await
        })
        .await?
        .err()
        .context("invalid snapshot prepared a CAS")?;
        assert_eq!(error.to_string(), reason);
    }
    for (pretty, duplicate, evidence, reason) in [
        (
            true,
            None,
            expected,
            "deployment record is not canonical JSON",
        ),
        (false, Some(CURRENT), expected, "invalid deployment record"),
        (
            false,
            None,
            crossed,
            "stale workspace deployment generation",
        ),
    ] {
        let mut fixture = registry(Fixture::new()?);
        fixture.pretty_current = pretty;
        fixture.duplicate_key_at = duplicate;
        let error = with_registry(fixture, 3, async |addr| {
            prepare_loopback_cas(&approved, &scope, evidence, addr).await
        })
        .await?
        .err()
        .context("invalid snapshot prepared a CAS")?;
        assert_eq!(error.to_string(), reason);
    }

    let mut fixture = registry(Fixture::new()?);
    fixture.pretty_current = true;
    with_registry(fixture, 3, async |addr| {
        let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
        let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
        approved
            .verify(&scope, expected, &registry, &catalog)
            .await?;
        Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn registry_cas_refuses_a_replacement_even_if_the_bytes_match() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    for operation in [None, Some("rollout"), Some("rollback")] {
        let fixture = Fixture::new()?;
        let approved = fixture.reviewed()?;
        let original = Bytes::from(fixture.current.to_string());
        let mut replacement = fixture.current.clone();
        if let Some(operation) = operation {
            replacement["state"] = json!("transitioning");
            replacement["operation"] = json!(operation);
        }
        let replacement = Bytes::from(replacement.to_string());
        let (result, trace) = trace_registry(registry(fixture), PutReply::Acknowledge, async |addr| {
            let cas = prepare_loopback_cas(&approved, &scope, expected()?, addr).await?;
            let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
            // The producer uses the decimal generation in its JSON API CAS.
            let producer = registry
                .put(CURRENT, replacement.clone(), WritePrecondition::MatchesVersion("42".into()))
                .await?;
            let WriteResult::Success { version } = producer else {
                anyhow::bail!("competing write was refused: {producer:?}");
            };
            let stale = cas.compare_and_swap().await?;
            assert!(matches!(stale, WriteResult::PreconditionFailed { current_version } if current_version == version));
            let (bytes, meta) = registry.get_bounded_with_generation(CURRENT, MAX_RECORD_BYTES).await?;
            assert_eq!(bytes, replacement);
            assert_eq!(meta.version, version);
            Ok(())
        }).await?;
        result?;
        assert_registry_puts(&trace, &["42", "42"]);
        assert_eq!(
            trace
                .iter()
                .rev()
                .find(|r| r.method == Method::PUT)
                .map(|r| &r.body),
            Some(&original)
        );
    }
    Ok(())
}

#[tokio::test]
async fn registry_cas_acknowledgement_outcome_checked_by_fresh_client() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    for (reply, generation) in [
        (PutReply::Acknowledge, 43),
        (PutReply::LoseAfterApply, 43),
        (PutReply::LoseBeforeApply, 42),
    ] {
        let fixture = Fixture::new()?;
        let approved = fixture.reviewed()?;
        let original = Bytes::from(fixture.current.to_string());
        let (result, trace) = trace_registry(registry(fixture), reply, async |addr| {
            let cas = prepare_loopback_cas(&approved, &scope, expected()?, addr).await?;
            let outcome = cas.compare_and_swap().await;
            if matches!(reply, PutReply::Acknowledge) {
                assert!(matches!(outcome?, WriteResult::Success { .. }));
            } else {
                assert_eq!(
                    outcome
                        .err()
                        .context("lost acknowledgement reported a definite outcome")?
                        .to_string(),
                    "deployment registry CAS could not be confirmed"
                );
            }

            let fresh = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
            let (bytes, meta) = fresh
                .get_bounded_with_generation(CURRENT, MAX_RECORD_BYTES)
                .await?;
            assert_eq!(bytes, original);
            assert_eq!(
                meta.version,
                format!(r#"{{"e_tag":"\"constant\"","version":"{generation}"}}"#)
            );
            Ok(())
        })
        .await?;
        result?;
        assert_registry_puts(&trace, &["42"]);
        assert_eq!(
            trace
                .iter()
                .find(|r| r.method == Method::PUT)
                .map(|r| &r.body),
            Some(&original)
        );
    }
    Ok(())
}

fn assert_registry_puts(trace: &[Request], generations: &[&str]) {
    let writes: Vec<_> = trace
        .iter()
        .filter(|request| !matches!(request.method, Method::GET | Method::HEAD))
        .collect();
    assert_eq!(writes.len(), generations.len(), "{trace:?}");
    for (request, generation) in writes.into_iter().zip(generations) {
        assert_eq!(request.method, Method::PUT);
        assert_eq!(
            (request.bucket.as_str(), request.key.as_str()),
            (REGISTRY, CURRENT)
        );
        assert_eq!(request.generation_match.as_deref(), Some(*generation));
    }
}

#[tokio::test]
async fn entrypoint_refuses_busy_or_oversized_deployment_through_real_gcs() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let expected = expected()?;
    for (pointer, value, reason, cause) in [
        ("/state", json!("transitioning"), "deployment is busy", None),
        (
            "/intended/0/revision",
            json!("x".repeat(MAX_RECORD_BYTES)),
            "read current deployment with its GCS generation",
            Some("storage error: object exceeds bounded read limit"),
        ),
    ] {
        let mut fixture = Fixture::new()?;
        *fixture
            .current
            .pointer_mut(pointer)
            .context("fixture pointer")? = value;
        let approved = fixture.reviewed()?;
        let error = with_registry(registry(fixture), 3, async |addr| {
            let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
            let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
            approved
                .verify(&scope, expected, &registry, &catalog)
                .await
                .map(|_| ())
        })
        .await?
        .err()
        .context("invalid deployment was accepted")?;
        assert_eq!(error.to_string(), reason);
        assert_eq!(error.source().map(ToString::to_string).as_deref(), cause);
    }
    Ok(())
}

#[tokio::test]
async fn entrypoint_bounds_allocation_and_claim_through_real_gcs() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let expected = expected()?;
    for (reads, stage) in [
        (1, "read independent workspace allocation"),
        (2, "read workspace identity claim"),
    ] {
        let mut fixture = Fixture::new()?;
        let record = if reads == 1 {
            &mut fixture.allocation
        } else {
            &mut fixture.claim
        };
        record["allocation"]["storage_bucket"] = json!("x".repeat(MAX_ALLOCATION_BYTES));
        let approved = fixture.reviewed()?;
        let error = with_registry(registry(fixture), reads, async |addr| {
            let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
            let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
            approved
                .verify(&scope, expected, &registry, &catalog)
                .await
                .map(|_| ())
        })
        .await?
        .err()
        .context("oversized allocation evidence was accepted")?;
        assert_eq!(error.to_string(), stage);
        assert_eq!(
            error.source().context("bounded GCS failure")?.to_string(),
            "storage error: object exceeds bounded read limit"
        );
    }
    Ok(())
}

#[tokio::test]
async fn entrypoint_refuses_unbound_clients_before_io() -> Result<()> {
    let fixture = Fixture::new()?;
    let approved = fixture.reviewed()?;
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    with_registry(registry(fixture), 0, async |addr| {
        let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
        let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
        let other = GcsStorageBackend::for_loopback_tests("example-other", addr)?;
        for (registry, catalog, message) in [
            (
                &other,
                &catalog,
                "registry client differs from the reviewed deployment binding",
            ),
            (
                &registry,
                &other,
                "catalog client differs from the reviewed workspace binding",
            ),
        ] {
            let error = approved
                .verify(&scope, expected()?, registry, catalog)
                .await
                .err()
                .context("unbound client was accepted")?;
            assert_eq!(error.to_string(), message);
        }
        Ok(())
    })
    .await??;
    Ok(())
}

fn registry(fixture: Fixture) -> Registry {
    Registry {
        fixture,
        generation: Some("42".into()),
        duplicate_key_at: None,
        pretty_current: false,
        raw_current: None,
        ledger: None,
        next_put: None,
        pending: None,
    }
}

#[test]
fn producer_vector_distinguishes_canonical_scope_order_from_wrong_sorts() -> Result<()> {
    let fixture = Fixture::new()?;
    let producer_digest = fixture.current["identitySha256"]
        .as_str()
        .context("producer digest")?;
    assert_eq!(fixture.reviewed()?.digest, producer_digest);

    let mut projection: IdentityProjection = serde_json::from_value(fixture.projection)?;
    projection.services.sort_unstable();
    let input_order = std::mem::take(&mut projection.scopes);

    let mut by_workspace = input_order
        .iter()
        .cloned()
        .map(|binding| {
            let scope = binding.scope.authority_scope()?;
            let workspace = scope.workspace_id().context("fixture workspace")?;
            Ok((
                (scope.tenant_id().to_owned(), workspace.to_owned()),
                binding,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    by_workspace.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));

    let mut by_raw_bucket = input_order.clone();
    by_raw_bucket.sort_unstable_by(|left, right| left.storage_bucket.cmp(&right.storage_bucket));

    let mut by_normalized_bucket = input_order.clone();
    by_normalized_bucket.sort_unstable_by(|left, right| {
        bucket_name(&left.storage_bucket).cmp(bucket_name(&right.storage_bucket))
    });

    for (order, scopes) in [
        ("input", input_order),
        (
            "tenant/workspace",
            by_workspace
                .into_iter()
                .map(|(_, binding)| binding)
                .collect(),
        ),
        ("raw bucket", by_raw_bucket),
        ("normalized bucket", by_normalized_bucket),
    ] {
        projection.scopes = scopes;
        let wrong_digest = hex::encode(Sha256::digest(to_canonical_bytes(&projection)?));
        assert_ne!(
            wrong_digest, producer_digest,
            "{order} ordering must change the digest"
        );
    }
    Ok(())
}

#[tokio::test]
async fn accepts_producer_vectors_with_the_exact_coherent_token() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    for operation in ["rollout", "rollback"] {
        let mut fixture = Fixture::new()?;
        if operation == "rollback" {
            fixture.current["operation"] = json!(operation);
            fixture.current["intended"][0]["revision"] = json!("api-example-older");
            fixture.current["scopes"]
                .as_array_mut()
                .context("scopes")?
                .reverse();
        }
        let approved = fixture.reviewed()?;
        for generation in ["42", "43"] {
            let mut registry = registry(fixture.clone());
            registry.generation = Some(generation.into());
            let token = verify(registry, &approved, &scope, expected()?, 3).await??;
            assert_eq!(
                token,
                format!(r#"{{"e_tag":"\"constant\"","version":"{generation}"}}"#)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn refuses_invalid_deployment_records_without_writes_or_split_reads() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let approved = Fixture::new()?.reviewed()?;
    for (pointer, value, message) in [
        ("", Value::Null, "read current deployment"),
        (
            "/version",
            json!(2),
            "unsupported deployment record version",
        ),
        ("/version", json!("3"), "invalid deployment record"),
        (
            "/identitySha256",
            json!("0".repeat(64)),
            "unreviewed deployment identity",
        ),
        ("/state", json!("transitioning"), "deployment is busy"),
        ("/state", json!("activating"), "invalid deployment record"),
        ("/operation", Value::Null, "invalid deployment record"),
        (
            "/attemptId",
            json!("33333333-3333-4333-8333-333333333333"),
            "stale deployment attempt",
        ),
        (
            "/attemptId",
            json!("123456781234432187651234567890ab"),
            "invalid deployment record",
        ),
        (
            "/scopes/0/generation",
            json!("22222222-2222-4222-8222-222222222222"),
            "ambiguous or changed",
        ),
        (
            "/scopes/0/generation",
            json!("44444444-4444-4444-8444-444444444444"),
            "stale workspace",
        ),
        (
            "/scopes/0/binding/storageBucket",
            json!("example-catalog"),
            "ambiguous or changed",
        ),
        (
            "/scopes/0/binding/allocationId",
            json!("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"),
            "ambiguous or changed",
        ),
        (
            "/scopes/0/binding/scope/tenantId",
            json!("tenant-b"),
            "ambiguous or changed",
        ),
        (
            "/scopes/0/binding/scope/root/workspaceId",
            json!("beta"),
            "ambiguous or changed",
        ),
        ("/scopes", json!([]), "ambiguous or changed"),
        ("/intended", json!([]), "intended services differ"),
        (
            "/intended/1/service",
            json!("api-example"),
            "intended services differ",
        ),
        (
            "/intended/0/image",
            Value::Null,
            "invalid deployment record",
        ),
        (
            "/intended/0/image",
            json!("example.invalid/release:latest"),
            "invalid immutable deployment target",
        ),
        (
            "/intended/0/revision",
            json!("api-example-older"),
            "invalid immutable deployment target",
        ),
        (
            "/intended/0/revision",
            json!("x".repeat(MAX_RECORD_BYTES)),
            "read current deployment",
        ),
    ] {
        let mut fixture = Fixture::new()?;
        *fixture
            .current
            .pointer_mut(pointer)
            .context("fixture pointer")? = value;
        let result = verify(registry(fixture), &approved, &scope, expected()?, 3).await?;
        let error = result.err().context("invalid evidence admitted")?;
        assert!(error.to_string().contains(message), "{pointer}: {error:#}");
    }

    Ok(())
}

#[tokio::test]
async fn refuses_ambiguous_records_and_invalid_tokens_without_fallback() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let approved = Fixture::new()?.reviewed()?;
    let mut fixture = Fixture::new()?;
    fixture.current["scopes"][1]["binding"] = fixture.current["scopes"][0]["binding"].clone();
    let error = verify(registry(fixture), &approved, &scope, expected()?, 3)
        .await?
        .err()
        .context("duplicate scope binding was accepted")?;
    assert_eq!(
        error.to_string(),
        "ambiguous or changed deployment scope bindings"
    );

    let mut duplicate = registry(Fixture::new()?);
    duplicate.duplicate_key_at = Some(CURRENT);
    let error = verify(duplicate, &approved, &scope, expected()?, 3)
        .await?
        .err()
        .context("duplicate JSON key was accepted")?;
    assert_eq!(error.to_string(), "invalid deployment record");
    let cause = error.source().context("JSON error")?.to_string();
    assert_eq!(
        cause.split(" at line ").next(),
        Some("duplicate field `state`")
    );
    for key in [ALLOCATION, CLAIM] {
        let mut duplicate = registry(Fixture::new()?);
        duplicate.duplicate_key_at = Some(key);
        let error = verify(duplicate, &approved, &scope, expected()?, 2)
            .await?
            .err()
            .context("duplicate allocation or claim field was accepted")?;
        assert_eq!(
            error.to_string(),
            "storage error: catalog allocation requires recovery; refusing storage access"
        );
    }

    for generation in [None, Some("0"), Some("-1"), Some("invalid")] {
        let mut registry = registry(Fixture::new()?);
        registry.generation = generation.map(str::to_owned);
        let result = verify(registry, &approved, &scope, expected()?, 3).await?;
        let error = result.err().context("invalid token admitted")?;
        assert!(
            error.to_string().contains("read current deployment"),
            "{error:#}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn refuses_missing_conflicting_or_uncommissioned_allocations_without_writes() -> Result<()> {
    const INVALID: &str =
        "storage error: catalog allocation requires recovery; refusing storage access";
    const MISMATCH: &str = "workspace allocation differs from the reviewed deployment binding";
    let approved = Fixture::new()?.reviewed()?;
    let evidence = expected()?;
    for scope in [
        AuthorityScope::workspace("tenant-c", "alpha")?,
        AuthorityScope::metastore("tenant-a", "alpha")?,
    ] {
        assert!(
            verify(registry(Fixture::new()?), &approved, &scope, evidence, 0)
                .await?
                .is_err()
        );
    }
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let crossed = ExpectedGeneration {
        generation: Uuid::parse_str("22222222-2222-4222-8222-222222222222")?,
        ..evidence
    };
    let error = verify(registry(Fixture::new()?), &approved, &scope, crossed, 3)
        .await?
        .err()
        .context("another workspace's deployment generation was accepted")?;
    assert_eq!(error.to_string(), "stale workspace deployment generation");
    for (side, pointer, value, reads, reason) in [
        (
            "registry",
            "",
            Value::Null,
            1,
            "read independent workspace allocation",
        ),
        ("local", "", Value::Null, 2, "read workspace identity claim"),
        ("registry", "/ready", json!(false), 2, INVALID),
        ("local", "/ready", json!(true), 2, INVALID),
        ("registry", "/version", json!(2), 2, INVALID),
        (
            "local",
            "/allocation/adopt_existing",
            json!(false),
            2,
            INVALID,
        ),
        ("both", "/allocation/tenant", json!("tenant-b"), 2, MISMATCH),
        ("both", "/allocation/workspace", json!("beta"), 2, MISMATCH),
        (
            "both",
            "/allocation/storage_bucket",
            json!("example-catalog"),
            2,
            MISMATCH,
        ),
        (
            "both",
            "/allocation/operation_id",
            json!("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"),
            2,
            MISMATCH,
        ),
        (
            "both",
            "/allocation/operation_id",
            json!("BBBBBBBB-BBBB-4BBB-BBBB-BBBBBBBBBBBB"),
            2,
            INVALID,
        ),
    ] {
        let mut fixture = Fixture::new()?;
        if side != "local" {
            *fixture
                .allocation
                .pointer_mut(pointer)
                .context("allocation pointer")? = value.clone();
        }
        if side != "registry" {
            *fixture
                .claim
                .pointer_mut(pointer)
                .context("claim pointer")? = value;
        }
        let error = verify(registry(fixture), &approved, &scope, evidence, reads)
            .await?
            .err()
            .context("invalid allocation evidence was accepted")?;
        assert_eq!(error.to_string(), reason, "{side}: {pointer}");
    }
    Ok(())
}

#[test]
fn rejects_invalid_reviewed_identity_at_the_authority_boundary() -> Result<()> {
    for (pointer, value) in [
        ("", Value::Null),
        ("/version", json!(2)),
        ("/registryBucket", json!("gs://example-registry")),
        ("/scopes/0/storageBucket", json!("gs://example-registry")),
        ("/services", json!(["api-example", "api-example"])),
    ] {
        let mut fixture = Fixture::new()?;
        *fixture
            .projection
            .pointer_mut(pointer)
            .context("projection pointer")? = value;
        assert!(fixture.reviewed().is_err(), "{pointer}");
    }
    Ok(())
}

#[test]
fn rejects_duplicate_scope_or_allocation_and_unsupported_environments() -> Result<()> {
    let mut fixture = Fixture::new()?;
    fixture.projection["scopes"][1]["scope"] = fixture.projection["scopes"][0]["scope"].clone();
    let error = fixture
        .reviewed()
        .err()
        .context("duplicate commissioned workspace was accepted")?;
    assert_eq!(error.to_string(), "duplicate commissioned workspace scope");

    let mut fixture = Fixture::new()?;
    fixture.projection["scopes"][1]["allocationId"] =
        fixture.projection["scopes"][0]["allocationId"].clone();
    let error = fixture
        .reviewed()
        .err()
        .context("duplicate allocation operation was accepted")?;
    assert_eq!(
        error.to_string(),
        "duplicate commissioned allocation operation"
    );

    for environment in ["prod", "production", "test"] {
        let mut fixture = Fixture::new()?;
        fixture.projection["environment"] = json!(environment);
        let error = fixture
            .reviewed()
            .err()
            .context("unsupported environment was accepted")?;
        assert_eq!(error.to_string(), "unsupported deployment identity");
    }
    Ok(())
}

#[tokio::test]
async fn refuses_positional_structs_and_unknown_nested_fields() -> Result<()> {
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let approved = Fixture::new()?.reviewed()?;
    let mut fixture = Fixture::new()?;
    let intent = &fixture.current["intended"][0];
    fixture.current["intended"][0] =
        json!([intent["service"], intent["image"], intent["revision"]]);
    let error = verify(registry(fixture), &approved, &scope, expected()?, 3)
        .await?
        .err()
        .context("positional service was accepted")?;
    assert_eq!(error.to_string(), "invalid deployment record");
    assert_eq!(
        error.source().context("wire shape cause")?.to_string(),
        "deployment evidence does not use the required JSON wire shape"
    );

    for pointer in ["/scopes/0/binding/scope", "/scopes/0/binding/scope/root"] {
        let mut fixture = Fixture::new()?;
        fixture
            .current
            .pointer_mut(pointer)
            .context("scope pointer")?["extra"] = json!(true);
        let bound = fixture.current["scopes"][0]["binding"]["scope"].clone();
        assert!(
            serde_json::from_value::<BoundScope>(bound).is_err(),
            "{pointer}"
        );
        let error = verify(registry(fixture), &approved, &scope, expected()?, 3)
            .await?
            .err()
            .context("unknown scope field was accepted")?;
        assert_eq!(error.to_string(), "invalid deployment record");
    }
    Ok(())
}

mod activation_hold;

mod lifecycle;
