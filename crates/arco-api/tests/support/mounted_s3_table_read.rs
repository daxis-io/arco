use super::*;

use std::sync::Mutex;

use arco_uc::s3_table_read::{
    S3TableReadBinding, S3TableReadIssueError, S3TableReadIssueRequest, S3TableReadIssuer,
    S3TableReadSession, S3TableReadVending,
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
        self.calls
            .lock()
            .unwrap()
            .push((request.role_arn.to_owned(), request.duration_seconds));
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
        role_arn: ROLE.into(),
        region: "us-east-2".into(),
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
