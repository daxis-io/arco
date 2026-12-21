use std::sync::{Arc, Mutex};

use arco_storage_object_store::ObjectStoreBackend;
use axum::Router;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use object_store::{ClientOptions, gcp::GoogleCloudStorageBuilder};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;

const REGISTRY: &str = "example-registry";
const CATALOG: &str = "example-catalog";
const ALLOCATION: &str = "tenant=tenant-a/workspace=alpha/admin/catalog-storage-allocation.json";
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
    generation: Option<&'static str>,
    duplicate_field: bool,
}

impl Registry {
    fn reply(&self, bucket: &str, key: &str) -> Response {
        let (value, generation) = match (bucket, key) {
            (REGISTRY, CURRENT) => (&self.fixture.current, self.generation),
            (REGISTRY, ALLOCATION) => (&self.fixture.allocation, Some("41")),
            (CATALOG, CLAIM) => (&self.fixture.claim, Some("40")),
            _ => return StatusCode::NOT_FOUND.into_response(),
        };
        if value.is_null() {
            return StatusCode::NOT_FOUND.into_response();
        }
        let mut body = value.to_string();
        if key == CURRENT && self.duplicate_field {
            body.insert_str(1, r#""state":"steady","#);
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
}

// Exercise the same coherent adapter primitive on every path, with a request
// trace that detects writes, retries, split reads, or an unexpected bucket.
async fn verify(
    registry: Registry,
    approved: &ReviewedDeployment,
    scope: &AuthorityScope,
    expected: ExpectedGeneration,
    reads: usize,
) -> Result<Result<String>> {
    let registry = Arc::new(registry);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let trace = Arc::clone(&requests);
    let app = Router::new().fallback(move |method: Method, uri: Uri, headers: HeaderMap| {
        let registry = Arc::clone(&registry);
        let trace = Arc::clone(&trace);
        async move {
            let decoded = object_store::path::Path::from_url_path(uri.path());
            let (bucket, key) = decoded
                .as_ref()
                .ok()
                .and_then(|path| path.as_ref().split_once('/'))
                .unwrap_or_else(|| ("", uri.path()));
            let Ok(mut trace) = trace.lock() else {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            trace.push((
                method,
                uri.query().map(str::to_owned),
                headers.contains_key(header::RANGE),
                bucket.to_owned(),
                key.to_owned(),
            ));
            registry.reply(bucket, key)
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let key = json!({
        "gcs_base_url": format!("http://{}", listener.local_addr()?),
        "disable_oauth": true, "client_email": "", "private_key": "", "private_key_id": ""
    })
    .to_string();
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        approved.verify_with(scope, expected, async |bucket, path, limit| {
            let gcs = Arc::new(
                GoogleCloudStorageBuilder::new()
                    .with_bucket_name(bucket)
                    .with_service_account_key(&key)
                    .with_client_options(ClientOptions::new().with_allow_http(true))
                    .build()?,
            );
            let (bytes, meta) =
                ObjectStoreBackend::new_with_conditional_write_store(gcs.clone(), gcs, None)
                    .with_generation_preconditions()
                    .get_bounded_with_generation(path, limit)
                    .await?;
            Ok((bytes, meta.version))
        }),
    )
    .await;
    server.abort();
    let trace = requests
        .lock()
        .map_err(|_| anyhow::anyhow!("request trace poisoned"))?;
    let expected_requests: Vec<_> = [
        (REGISTRY, ALLOCATION),
        (CATALOG, CLAIM),
        (REGISTRY, CURRENT),
    ]
    .into_iter()
    .take(reads)
    .map(|(bucket, key)| (Method::GET, None, false, bucket.to_owned(), key.to_owned()))
    .collect();
    assert_eq!(*trace, expected_requests, "{result:?}");
    drop(trace);
    Ok(result?)
}

fn registry(fixture: Fixture) -> Registry {
    Registry {
        fixture,
        generation: Some("42"),
        duplicate_field: false,
    }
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
            registry.generation = Some(generation);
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
            json!("33333333-3333-4333-8333-333333333333"),
            "stale workspace",
        ),
        (
            "/scopes/0/binding/storageBucket",
            json!("example-catalog"),
            "ambiguous or changed",
        ),
        (
            "/scopes/0/binding/allocationId",
            json!("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb"),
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
    fixture.current["scopes"][1] = fixture.current["scopes"][0].clone();
    assert!(
        verify(registry(fixture), &approved, &scope, expected()?, 3)
            .await?
            .is_err()
    );
    let mut duplicate = registry(Fixture::new()?);
    duplicate.duplicate_field = true;
    assert!(
        verify(duplicate, &approved, &scope, expected()?, 3)
            .await?
            .is_err()
    );
    for generation in [None, Some("0"), Some("-1"), Some("invalid")] {
        let mut registry = registry(Fixture::new()?);
        registry.generation = generation;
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
    for (side, pointer, value, reads) in [
        ("registry", "", Value::Null, 1),
        ("local", "", Value::Null, 2),
        ("registry", "/ready", json!(false), 2),
        ("local", "/ready", json!(true), 2),
        ("registry", "/version", json!(2), 2),
        ("local", "/allocation/adopt_existing", json!(false), 2),
        ("both", "/allocation/tenant", json!("tenant-b"), 2),
        ("both", "/allocation/workspace", json!("beta"), 2),
        (
            "both",
            "/allocation/storage_bucket",
            json!("example-catalog"),
            2,
        ),
        (
            "both",
            "/allocation/operation_id",
            json!("bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb"),
            2,
        ),
        (
            "both",
            "/allocation/operation_id",
            json!("AAAAAAAA-AAAA-4AAA-AAAA-AAAAAAAAAAAA"),
            2,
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
        assert!(
            verify(registry(fixture), &approved, &scope, evidence, reads)
                .await?
                .is_err(),
            "{side}: {pointer}"
        );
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
        ("/scopes/0/scope/tenantId", json!("tenant-a")),
        (
            "/scopes/0/allocationId",
            json!("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"),
        ),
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
