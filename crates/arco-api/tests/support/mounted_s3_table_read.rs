use super::*;

use std::sync::Mutex;

use arco_uc::s3_table_read::{
    S3TableReadBinding, S3TableReadIssueError, S3TableReadIssueRequest, S3TableReadIssuer,
    S3TableReadProvider, S3TableReadSession, S3TableReadVending,
};
use chrono::{DateTime, TimeDelta, Utc};

const ROLE: &str = "arn:aws:iam::111122223333:role/orders-reader";
const REQUEST_ID: &str = "mounted-s3-read-fixture";

struct FixtureIssuer {
    calls: Mutex<Vec<(String, i32)>>,
    expires_at: DateTime<Utc>,
}

#[async_trait::async_trait]
impl S3TableReadIssuer for FixtureIssuer {
    async fn issue(
        &self,
        request: S3TableReadIssueRequest<'_>,
    ) -> Result<S3TableReadSession, S3TableReadIssueError> {
        let S3TableReadIssueRequest::Aws {
            role_arn,
            duration_seconds,
            ..
        } = request
        else {
            return Err(S3TableReadIssueError);
        };
        self.calls
            .lock()
            .unwrap()
            .push((role_arn.to_owned(), duration_seconds));
        Ok(S3TableReadSession {
            access_key_id: "fixture-access-key".into(),
            secret_access_key: "fixture-secret-key".into(),
            session_token: "fixture-session-token".into(),
            expires_at: self.expires_at,
        })
    }
}

#[tokio::test]
async fn mounted_s3_table_read_credentials_follow_the_bearer_scope() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let url = format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/orders/");
    let table = register_external_delta_table(&storage, &url).await;
    seed_table_read_authority(&storage, STORAGE_ROOT, &table.id, &table.name, READER, true).await;

    let other = TableReadFixture {
        tenant: "other-tenant".into(),
        workspace: "other-workspace".into(),
        table_id: table.id.clone(),
        parquet: Bytes::new(),
        storage: ScopedStorage::new(backend.clone(), "other-tenant", "other-workspace").unwrap(),
    };
    seed_table_read_authority(
        &other.storage,
        STORAGE_ROOT,
        &table.id,
        &table.name,
        READER,
        false,
    )
    .await;
    revoke_fixture_select(&other, READER).await;

    let issuer = Arc::new(FixtureIssuer {
        calls: Mutex::default(),
        expires_at: Utc::now() + TimeDelta::minutes(10),
    });
    let binding = S3TableReadBinding {
        tenant: TENANT.into(),
        workspace: WORKSPACE.into(),
        table_id: table.id.parse().unwrap(),
        url: url.clone(),
        external_location_id: "location_table_read".into(),
        storage_credential_id: "credential_table_read".into(),
        provider: S3TableReadProvider::Aws {
            role_arn: ROLE.into(),
            region: "us-east-2".into(),
        },
        max_ttl_seconds: 1200,
    };
    let router = ServerBuilder::new()
        .config(production_rs256_config(STORAGE_ROOT))
        .storage_backend(backend)
        .build()
        .test_router_with_s3_table_read(S3TableReadVending::new(binding, issuer.clone()).unwrap());
    let request = |token: &str, tenant: &str, workspace: &str| {
        Request::post("/api/2.1/unity-catalog/temporary-table-credentials")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header("X-Tenant-Id", tenant)
            .header("X-Workspace-Id", workspace)
            .header("X-Request-Id", REQUEST_ID)
            .body(Body::from(
                json!({"table_id": table.id, "operation": "READ", "requested_ttl_seconds": 900})
                    .to_string(),
            ))
            .unwrap()
    };

    let reader = table_read_rs256_jwt(TENANT, WORKSPACE, READER);
    for (index, (tenant, workspace)) in [(TENANT, WORKSPACE), (&other.tenant, &other.workspace)]
        .into_iter()
        .enumerate()
    {
        let response = router
            .clone()
            .oneshot(request(&reader, tenant, workspace))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "headers for {tenant}/{workspace}"
        );
        assert_fixture_session(response, &url, issuer.expires_at).await;
        assert_eq!(issuer.calls.lock().unwrap().len(), index + 1);
    }

    let wrong_scope = table_read_rs256_jwt(&other.tenant, &other.workspace, READER);
    let response = router
        .oneshot(request(&wrong_scope, TENANT, WORKSPACE))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    let denied: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        denied.pointer("/error/message"),
        Some(&json!("credential_scope_denied:authz_absence_of_allow"))
    );
    assert!(denied.get("aws_temp_credentials").is_none());
    assert!(denied.get("expiration_time").is_none());
    assert_eq!(
        issuer.calls.lock().unwrap().as_slice(),
        [(ROLE.to_owned(), 900), (ROLE.to_owned(), 900)]
    );
}

async fn register_external_delta_table(storage: &ScopedStorage, url: &str) -> arco_catalog::Table {
    table_read_catalog(storage)
        .await
        .register_table_in_schema(
            "default",
            "analytics",
            RegisterTableInSchemaRequest {
                name: "orders".into(),
                description: None,
                location: Some(url.into()),
                format: Some("delta".into()),
                table_type: Some("EXTERNAL".into()),
                properties: None,
                columns: vec![],
            },
            WriteOptions::default(),
        )
        .await
        .unwrap()
}

async fn assert_fixture_session(response: Response, url: &str, expires_at: DateTime<Utc>) {
    for (name, value) in [("cache-control", "no-store"), ("x-request-id", REQUEST_ID)] {
        assert_eq!(response.headers().get_all(name).iter().count(), 1, "{name}");
        assert_eq!(response.headers().get(name).unwrap(), value);
    }
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "aws_temp_credentials": {
                "access_key_id": "fixture-access-key",
                "secret_access_key": "fixture-secret-key",
                "session_token": "fixture-session-token"
            },
            "expiration_time": expires_at.timestamp_millis(),
            "url": url
        })
    );
    assert!(expires_at.timestamp_millis() > Utc::now().timestamp_millis());
}

const R2_ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
const R2_KEY_ID: &str = "mounted-synthetic-r2-parent-id";
const R2_SECRET: &str = "mounted-synthetic-r2-parent-secret";

fn r2_config(table_id: &str, url: &str) -> Config {
    let mut config = production_rs256_config(STORAGE_ROOT);
    config.posture = Posture::Dev;
    config.unity_catalog.s3_table_read = Some(
        serde_json::from_value(json!({
            "tenant": TENANT,
            "workspace": WORKSPACE,
            "table_id": table_id,
            "url": url,
            "external_location_id": "location_table_read",
            "storage_credential_id": "credential_table_read",
            "provider": {"type": "r2", "account_id": R2_ACCOUNT, "bucket": url.split('/').nth(2).unwrap(), "jurisdiction": "fedramp"},
            "max_ttl_seconds": 1200
        }))
        .unwrap(),
    );
    config
}

async fn seed_r2_authority(storage: &ScopedStorage, table: &arco_catalog::Table) {
    seed_table_read_authority(storage, STORAGE_ROOT, &table.id, &table.name, READER, false).await;
    let scope =
        ControlPlaneScope::workspace_alias(storage.tenant_id(), storage.workspace_id()).unwrap();
    let [(_, mut credential), ..] =
        table_read_storage_mutations(STORAGE_ROOT, storage.tenant_id(), storage.workspace_id());
    let MetastoreMutation::StorageCredentialUpserted(record) = &mut credential else {
        unreachable!("expected storage credential fixture");
    };
    record.cloud = "r2".into();
    let ledger = MetastoreLedger::new(storage.clone()).unwrap();
    ledger
        .append_event(&MetastoreEvent::new_scoped(
            &scope,
            "r2_credential",
            next_fixture_sequence(&ledger).await,
            credential,
        ))
        .await
        .unwrap();
    publish_current_metastore_projection(storage, &ProjectionRegistry::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn mounted_r2_read_requires_exact_bearer_scope_principal_and_table() {
    let backend = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
    let url = format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/orders/");
    let table = register_external_delta_table(&storage, &url).await;
    seed_r2_authority(&storage, &table).await;

    let other_workspace = "other-workspace";
    let other = ScopedStorage::new(backend.clone(), TENANT, other_workspace).unwrap();
    let other_table = register_external_delta_table(
        &other,
        &format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={other_workspace}/orders/"),
    )
    .await;
    seed_r2_authority(&other, &other_table).await;
    let other_tenant = "other-tenant";
    let foreign = ScopedStorage::new(backend.clone(), other_tenant, WORKSPACE).unwrap();
    let foreign_table = register_external_delta_table(
        &foreign,
        &format!("{STORAGE_ROOT}/tenant={other_tenant}/workspace={WORKSPACE}/orders/"),
    )
    .await;
    seed_r2_authority(&foreign, &foreign_table).await;

    let mut config = r2_config(&table.id, &url);
    config.unity_catalog.r2_table_read_enabled = true;
    config.unity_catalog.r2_table_read_parent_access_key_id = Some(R2_KEY_ID.into());
    config.unity_catalog.r2_table_read_parent_secret_access_key = Some(R2_SECRET.into());
    let router = ServerBuilder::new()
        .config(config)
        .storage_backend(backend)
        .build()
        .test_router();

    for (tenant, workspace, id, principal, expected) in [
        (TENANT, WORKSPACE, table.id.as_str(), READER, StatusCode::OK),
        (
            TENANT,
            WORKSPACE,
            table.id.as_str(),
            "no-grant",
            StatusCode::FORBIDDEN,
        ),
        (
            TENANT,
            other_workspace,
            other_table.id.as_str(),
            READER,
            StatusCode::FORBIDDEN,
        ),
        (
            other_tenant,
            WORKSPACE,
            foreign_table.id.as_str(),
            READER,
            StatusCode::FORBIDDEN,
        ),
    ] {
        let token = table_read_rs256_jwt(tenant, workspace, principal);
        let response = router
            .clone()
            .oneshot(
                Request::post("/api/2.1/unity-catalog/temporary-table-credentials")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("X-Tenant-Id", tenant)
                    .header("X-Workspace-Id", workspace)
                    .body(Body::from(
                        json!({"table_id": id, "operation": "READ", "requested_ttl_seconds": 900})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        if expected == StatusCode::OK {
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        }
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        if expected == StatusCode::OK {
            assert_eq!(body["url"], url);
            assert!(body["aws_temp_credentials"]["access_key_id"] == R2_KEY_ID);
            assert!(
                body["aws_temp_credentials"]["session_token"]
                    .as_str()
                    .is_some()
            );
        } else {
            assert!(body.get("aws_temp_credentials").is_none());
            assert!(body.get("expiration_time").is_none());
            if tenant != TENANT || workspace != WORKSPACE {
                assert_eq!(
                    body["error"]["message"],
                    "credential_scope_denied:s3_table_read_binding_mismatch"
                );
            }
        }
    }
}

#[tokio::test]
async fn mounted_r2_startup_refuses_disabled_production_or_partial_configuration() {
    let url = format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/orders/");
    let config = r2_config("019b2345-789a-7000-8000-0123456789ab", &url);
    assert!(!config.unity_catalog.r2_table_read_enabled);
    for (enabled, posture, id, secret, reason) in [
        (
            false,
            Posture::Dev,
            Some(R2_KEY_ID),
            Some(R2_SECRET),
            "ListObjectsV2 prefix isolation is unqualified",
        ),
        (
            true,
            Posture::Private,
            Some(R2_KEY_ID),
            Some(R2_SECRET),
            "ListObjectsV2 prefix isolation is unqualified",
        ),
        (
            true,
            Posture::Public,
            Some(R2_KEY_ID),
            Some(R2_SECRET),
            "ListObjectsV2 prefix isolation is unqualified",
        ),
        (
            true,
            Posture::Dev,
            Some(R2_KEY_ID),
            None,
            "requires ARCO_UC_R2_TABLE_READ_PARENT_ACCESS_KEY_ID and ARCO_UC_R2_TABLE_READ_PARENT_SECRET_ACCESS_KEY",
        ),
        (
            true,
            Posture::Dev,
            None,
            Some(R2_SECRET),
            "requires ARCO_UC_R2_TABLE_READ_PARENT_ACCESS_KEY_ID and ARCO_UC_R2_TABLE_READ_PARENT_SECRET_ACCESS_KEY",
        ),
        (
            true,
            Posture::Dev,
            Some(R2_KEY_ID),
            Some(""),
            "requires a non-empty parent access key ID and secret",
        ),
    ] {
        let mut config = config.clone();
        config.unity_catalog.r2_table_read_enabled = enabled;
        config.posture = posture;
        config.unity_catalog.r2_table_read_parent_access_key_id = id.map(Into::into);
        config.unity_catalog.r2_table_read_parent_secret_access_key = secret.map(Into::into);
        for diagnostics in [
            format!("{config:?}"),
            serde_json::to_string(&config).unwrap(),
        ] {
            assert!(!diagnostics.contains(R2_SECRET));
            assert!(!diagnostics.contains(R2_KEY_ID));
        }
        assert_r2_startup_refusal(config, reason).await;
    }
}

#[tokio::test]
async fn mounted_r2_startup_requires_authenticated_uc_and_r2_binding() {
    let url = format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/orders/");
    let mut config = r2_config("019b2345-789a-7000-8000-0123456789ab", &url);
    config.unity_catalog.r2_table_read_enabled = true;
    config.unity_catalog.r2_table_read_parent_access_key_id = Some(R2_KEY_ID.into());
    config.unity_catalog.r2_table_read_parent_secret_access_key = Some(R2_SECRET.into());

    for (debug, uc_enabled) in [(true, true), (false, false)] {
        let mut config = config.clone();
        config.debug = debug;
        config.unity_catalog.enabled = uc_enabled;
        assert_r2_startup_refusal(
            config,
            "UC R2 table READ requires the authenticated UC facade",
        )
        .await;
    }

    let reason = "UC R2 table READ settings require an R2 binding";
    let mut aws = config.clone();
    aws.unity_catalog.s3_table_read.as_mut().unwrap().provider = S3TableReadProvider::Aws {
        role_arn: ROLE.into(),
        region: "us-east-2".into(),
    };
    assert_r2_startup_refusal(aws, reason).await;

    config.unity_catalog.s3_table_read = None;
    assert_r2_startup_refusal(config, reason).await;
}

async fn assert_r2_startup_refusal(config: Config, reason: &str) {
    use arco_core::lifecycle::{Lifecycle, LifecycleConfig};

    let server = ServerBuilder::new()
        .config(config)
        .storage_backend(Arc::new(MemoryBackend::new()))
        .build();
    let Err(error) = server
        .bind(Lifecycle::new(LifecycleConfig::default()))
        .await
    else {
        unreachable!("invalid R2 startup must fail before binding");
    };
    let error = error.to_string();
    assert!(!error.contains(R2_SECRET));
    assert!(!error.contains(R2_KEY_ID));
    assert!(error.contains(reason), "{error}");
}

#[test]
fn mounted_r2_loads_parent_credentials_separately_and_redacts_config_errors() {
    const CASE: &str = "ARCO_TEST_R2_PARENT_CONFIG_CASE";
    const ACCESS_KEY_ID: &str = "ARCO_UC_R2_TABLE_READ_PARENT_ACCESS_KEY_ID";
    const SECRET_ACCESS_KEY: &str = "ARCO_UC_R2_TABLE_READ_PARENT_SECRET_ACCESS_KEY";
    const SECRET_FILE: &str = "ARCO_UC_R2_TABLE_READ_PARENT_SECRET_ACCESS_KEY_FILE";

    if let Ok(case) = std::env::var(CASE) {
        let config = Config::from_env();
        if case == "valid" {
            let uc = config.unwrap().unity_catalog;
            assert!(uc.r2_table_read_enabled);
            let binding = uc.s3_table_read.unwrap();
            assert!(matches!(binding.provider, S3TableReadProvider::R2(_)));
            assert!(uc.r2_table_read_parent_access_key_id.unwrap().expose_str() == R2_KEY_ID);
            assert!(
                uc.r2_table_read_parent_secret_access_key
                    .unwrap()
                    .expose_str()
                    == R2_SECRET
            );
        } else {
            let error = config.unwrap_err().to_string();
            assert!(error.contains("invalid ARCO_UC_R2_TABLE_READ_PARENT_SECRET_ACCESS_KEY"));
            assert!(!error.contains(R2_SECRET));
            assert!(!error.contains(R2_KEY_ID));
        }
        return;
    }

    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("r2-parent-secret");
    let url = format!("{STORAGE_ROOT}/tenant={TENANT}/workspace={WORKSPACE}/orders/");
    let config = r2_config("019b2345-789a-7000-8000-0123456789ab", &url);
    let binding = serde_json::to_string(&config.unity_catalog.s3_table_read.unwrap()).unwrap();
    // Set environment variables in an isolated copy of this test process.
    for case in ["valid", "both_sources", "empty_file"] {
        std::fs::write(&file, if case == "empty_file" { "" } else { R2_SECRET }).unwrap();
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .env_clear()
            .env(CASE, case)
            .env("ARCO_ENVIRONMENT", "dev")
            .env("ARCO_API_PUBLIC", "false")
            .env("ARCO_UC_S3_TABLE_READ_BINDING", &binding)
            .env("ARCO_UC_R2_TABLE_READ_ENABLED", "true")
            .env(ACCESS_KEY_ID, R2_KEY_ID)
            .env(SECRET_FILE, &file)
            .args([
                "--exact",
                "mounted_s3_table_read::mounted_r2_loads_parent_credentials_separately_and_redacts_config_errors",
            ]);
        if case == "both_sources" {
            command.env(SECRET_ACCESS_KEY, R2_SECRET);
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "R2 config fixture failed: {case}");
        // An unmatched libtest filter exits successfully, so also require one test.
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    }
}
