//! Exercise the pinned Lakekeeper table router against the loopback Arco fixture.

use std::net::SocketAddr;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use lakekeeper::api::iceberg::v1::tables::{
    LoadTableCredentialsRequest, LoadTableRequest, TablesService,
};
use lakekeeper::api::iceberg::v1::*;
use lakekeeper::api::{LoadCredentialsResponse, ThreadSafe};
use serde::Deserialize;
use serde_json::Value;
use tower::ServiceExt;

const TABLES_PATH: &str = "/v1/arco/namespaces/sales/tables";

tokio::task_local! {
    static AUTHORIZATION: Option<HeaderValue>;
}

async fn bridge_headers(request: Request, next: Next) -> Response {
    let authorization = request.headers().get(header::AUTHORIZATION).cloned();
    AUTHORIZATION.scope(authorization, next.run(request)).await
}

#[derive(Clone)]
struct Arco {
    client: reqwest::Client,
    address: SocketAddr,
}

impl ThreadSafe for Arco {}

fn unsupported<T>() -> Result<T> {
    Err(ErrorModel::not_implemented(
        "Operation outside the spike",
        "NotImplementedException",
        None,
    )
    .into())
}

fn invalid_response(error: reqwest::Error) -> IcebergErrorResponse {
    ErrorModel::internal(
        "Arco loopback request failed",
        "InternalServerError",
        Some(Box::new(error)),
    )
    .into()
}

struct Adapter;

#[lakekeeper::async_trait::async_trait]
impl TablesService<Arco> for Adapter {
    async fn load_table(
        parameters: TableParameters,
        request: LoadTableRequest,
        state: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<LoadTableResultOrNotModified> {
        let name = parameters.table.name.as_str();
        if parameters.prefix.as_ref().map(Prefix::as_str) != Some("arco")
            || parameters.table.namespace.as_ref().as_slice() != ["sales"]
            || request != LoadTableRequest::default()
            || name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return unsupported();
        }

        let arco = state.v1_state;
        let mut load = arco.client.get(format!(
            "http://{}/iceberg{TABLES_PATH}/{name}",
            arco.address
        ));
        if let Some(token) = AUTHORIZATION.with(Clone::clone) {
            load = load.header(header::AUTHORIZATION, token);
        }
        let response = load.send().await.map_err(invalid_response)?;
        if !response.status().is_success() {
            return Err(response.json().await.map_err(invalid_response)?);
        }
        let etag = response
            .headers()
            .get(header::ETAG)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let mut table: LoadTableResult = response.json().await.map_err(invalid_response)?;
        table.etag = etag.map(Into::into);
        Ok(LoadTableResultOrNotModified::LoadTableResult(table))
    }

    async fn list_tables(
        _: NamespaceParameters,
        _: ListTablesQuery,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<ListTablesResponse> {
        unsupported()
    }

    async fn create_table(
        _: NamespaceParameters,
        _: CreateTableRequest,
        _: impl Into<DataAccessMode> + Send,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<LoadTableResult> {
        unsupported()
    }

    async fn register_table(
        _: NamespaceParameters,
        _: RegisterTableRequest,
        _: impl Into<DataAccessMode> + Send,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<LoadTableResult> {
        unsupported()
    }

    async fn load_table_credentials(
        _: TableParameters,
        _: LoadTableCredentialsRequest,
        _: DataAccess,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<LoadCredentialsResponse> {
        unsupported()
    }

    async fn commit_table(
        _: TableParameters,
        _: CommitTableRequest,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<CommitTableResponse> {
        unsupported()
    }

    async fn drop_table(
        _: TableParameters,
        _: DropParams,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<()> {
        unsupported()
    }

    async fn table_exists(
        _: TableParameters,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<()> {
        unsupported()
    }

    async fn rename_table(
        _: Option<Prefix>,
        _: RenameTableRequest,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<()> {
        unsupported()
    }

    async fn commit_transaction(
        _: Option<Prefix>,
        _: CommitTransactionRequest,
        _: ApiContext<Arco>,
        _: RequestMetadata,
    ) -> Result<()> {
        unsupported()
    }
}

#[derive(Deserialize)]
struct Fixture {
    address: SocketAddr,
    token: String,
    wrong_signature_token: String,
    tables: [FixtureTable; 2],
}

#[derive(Deserialize)]
struct FixtureTable {
    name: String,
    table_uuid: String,
    metadata_location: String,
}

#[tokio::test]
async fn upstream_load_table_uses_arco_state_and_authentication() {
    let ready = std::env::var_os("ARCO_LAKEKEEPER_READY").expect("fixture readiness path");
    let fixture: Fixture = serde_json::from_slice(&std::fs::read(ready).unwrap()).unwrap();
    assert!(fixture.address.ip().is_loopback());
    let arco = Arco {
        address: fixture.address,
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap(),
    };
    let router = axum::Router::new()
        .nest("/v1", tables::router::<Adapter, Arco>())
        .with_state(ApiContext {
            v1_state: arco.clone(),
        })
        .layer(axum::Extension(RequestMetadata::new_unauthenticated()))
        .layer(middleware::from_fn(bridge_headers));

    let direct = |path: &str| {
        arco.client
            .get(format!("http://{}/iceberg{path}", arco.address))
            .bearer_auth(&fixture.token)
            .send()
    };
    let route = |path: &str, token: Option<&str>| {
        let mut request = Request::builder().uri(path);
        if let Some(token) = token {
            request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        router.clone().oneshot(request.body(Body::empty()).unwrap())
    };
    let [orders, returns] = &fixture.tables;
    assert_ne!(orders.table_uuid, returns.table_uuid);
    assert_ne!(orders.metadata_location, returns.metadata_location);
    for table in &fixture.tables {
        let path = format!("{TABLES_PATH}/{}", table.name);
        let arco_response = direct(&path).await.unwrap();
        assert_eq!(arco_response.status(), StatusCode::OK);
        let response = route(&path, Some(&fixture.token)).await.unwrap();
        let status = response.status();
        let etag = response.headers().get(header::ETAG).cloned();
        let body = read_json(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            &etag.unwrap(),
            arco_response.headers().get(header::ETAG).unwrap()
        );
        assert_eq!(body["metadata-location"], table.metadata_location);
        assert_eq!(body["metadata"]["table-uuid"], table.table_uuid);
        assert_eq!(body["metadata"]["properties"]["spike"], table.name);
        assert!(body.get("storage-credentials").is_none(), "{body}");
        assert!(body.get("remote-signing-config").is_none(), "{body}");
        assert!(body.get("config").is_none(), "{body}");
    }

    let unknown = format!("{TABLES_PATH}/unknown");
    let arco_missing = direct(&unknown).await.unwrap();
    let missing = route(&unknown, Some(&fixture.token)).await.unwrap();
    assert_eq!(arco_missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let arco_error: Value = arco_missing.json().await.unwrap();
    let error = read_json(missing).await;
    assert_eq!(error["error"]["type"], "NoSuchTableException");
    for field in ["code", "type", "message"] {
        assert_eq!(error["error"][field], arco_error["error"][field]);
    }

    let path = format!("{TABLES_PATH}/{}", orders.name);
    for token in [
        None,
        Some("invalid"),
        Some(fixture.wrong_signature_token.as_str()),
    ] {
        let denied = route(&path, token).await.unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        assert!(!denied.headers().contains_key(header::ETAG));
        let denied = read_json(denied).await;
        assert!(denied.get("metadata").is_none(), "{denied}");
        assert!(denied.get("metadata-location").is_none(), "{denied}");
        let body = denied.to_string();
        for table in &fixture.tables {
            assert!(!body.contains(&table.metadata_location), "{body}");
            assert!(!body.contains(&table.table_uuid), "{body}");
        }
    }

    let commit = Request::builder()
        .method("POST")
        .uri(path.as_str())
        .header(header::AUTHORIZATION, format!("Bearer {}", fixture.token))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"requirements":[],"updates":[]}"#))
        .unwrap();
    let response = router.oneshot(commit).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
    println!(
        "Lakekeeper returned both Arco table identities and ETags, preserved Arco's 404, exposed no credentials, and rejected missing, malformed, and wrong-signature JWTs. POST returned 501."
    );
}

async fn read_json(response: Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap()
}
