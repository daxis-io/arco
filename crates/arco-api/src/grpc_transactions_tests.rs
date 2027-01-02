//! Round-trip tests for gRPC control-plane transaction transport.

// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::default_trait_access)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint, Server};

use super::service;
use crate::server::AppState;
use crate::{config::Posture, rate_limit::RateLimitConfig};
use arco_catalog::{CatalogError, CatalogReader, SyncCompactor, Tier1Compactor};
use arco_core::control_plane_transactions::ControlPlaneTxPaths;
use arco_core::storage::{MemoryBackend, StorageBackend};
use arco_core::sync_compact::{SyncCompactRequest, SyncCompactResponse};
use arco_core::{ControlPlaneTxDomain, ScopedStorage};
use arco_proto::arco::catalog::v1::{
    CatalogDdlOperation, ColumnDefinition, CreateCatalogOp, CreateSchemaOp, DropTableOp,
    RegisterTableOp, RenameTableOp, UpdateTableOp, catalog_ddl_operation,
};
use arco_proto::arco::controlplane::v1::{
    ApplyCatalogDdlRequest, CommitOrchestrationBatchRequest, CommitRootTransactionRequest,
    DomainMutation, GetCatalogTransactionRequest, GetOrchestrationTransactionRequest,
    GetRootTransactionRequest, OrchestrationBatchSpec, TransactionStatus,
    control_plane_transaction_service_client::ControlPlaneTransactionServiceClient,
    domain_mutation,
};
use arco_proto::arco::orchestration::v1::{
    OrchestrationEventEnvelope, RunCancelRequested, TaskError, TaskErrorCategory, TaskFinished,
    TaskOutcome, orchestration_event_envelope,
};

#[path = "../tests/support/catalog_grants.rs"]
mod catalog_grants;
#[path = "../tests/support/transaction_runs.rs"]
mod transaction_runs;

const TENANT: &str = "test-tenant";
const WORKSPACE: &str = "test-workspace";
const TEST_JWT_SECRET: &str = "grpc-transaction-secret";
const TEST_JWT_ISSUER: &str = "https://issuer.example";
const TEST_JWT_AUDIENCE: &str = "arco-api";
const TEST_USER_ID: &str = "grpc-tester";
const SCHEMA: &str = "fixture";

/// Registers table `name` in the seeded [`SCHEMA`].
fn catalog_request(idempotency_key: &str, request_id: &str, name: &str) -> ApplyCatalogDdlRequest {
    catalog_register_table_request(idempotency_key, request_id, "default", SCHEMA, name)
}

/// Makes the test user a metastore administrator and creates [`SCHEMA`].
async fn seed_catalog(backend: &Arc<dyn StorageBackend>) -> Result<()> {
    let storage = scoped_storage(Arc::clone(backend));
    catalog_grants::seed_metastore_admin(&storage, TEST_USER_ID).await?;
    catalog_grants::seed_schema(&storage, SCHEMA).await
}

fn catalog_create_catalog_request(
    idempotency_key: &str,
    request_id: &str,
    name: &str,
) -> ApplyCatalogDdlRequest {
    let _ = idempotency_key;
    let _ = request_id;
    ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::CreateCatalog(CreateCatalogOp {
                catalog: name.to_string(),
                description: Some("grpc transaction catalog".to_string()),
            })),
        }),
    }
}

fn catalog_create_schema_request(
    idempotency_key: &str,
    request_id: &str,
    catalog_name: &str,
    schema_name: &str,
) -> ApplyCatalogDdlRequest {
    let _ = idempotency_key;
    let _ = request_id;
    ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::CreateSchema(CreateSchemaOp {
                catalog: catalog_name.to_string(),
                schema: schema_name.to_string(),
                description: Some("grpc transaction test".to_string()),
            })),
        }),
    }
}

fn catalog_register_table_request(
    idempotency_key: &str,
    request_id: &str,
    catalog_name: &str,
    schema_name: &str,
    table_name: &str,
) -> ApplyCatalogDdlRequest {
    let _ = idempotency_key;
    let _ = request_id;
    ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::RegisterTable(RegisterTableOp {
                catalog: catalog_name.to_string(),
                schema: schema_name.to_string(),
                table: table_name.to_string(),
                description: Some("grpc transaction table".to_string()),
                location: None,
                format: None,
                columns: vec![ColumnDefinition {
                    name: "id".to_string(),
                    data_type: "STRING".to_string(),
                    is_nullable: false,
                    ordinal: 0,
                    description: None,
                }],
            })),
        }),
    }
}

fn catalog_rename_table_request(
    idempotency_key: &str,
    request_id: &str,
    catalog_name: &str,
    schema_name: &str,
    old_table_name: &str,
    new_table_name: &str,
) -> ApplyCatalogDdlRequest {
    let _ = idempotency_key;
    let _ = request_id;
    ApplyCatalogDdlRequest {
        ddl: Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::RenameTable(RenameTableOp {
                catalog: catalog_name.to_string(),
                schema: schema_name.to_string(),
                table: old_table_name.to_string(),
                new_table: new_table_name.to_string(),
            })),
        }),
    }
}

fn orchestration_request(
    idempotency_key: &str,
    request_id: &str,
    run_id: &str,
) -> CommitOrchestrationBatchRequest {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    static IDS: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    let _ = idempotency_key;
    let _ = request_id;
    CommitOrchestrationBatchRequest {
        events: vec![OrchestrationEventEnvelope {
            event_id: IDS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .expect("fixture event IDs")
                .entry(run_id.to_string())
                .or_insert_with(|| ulid::Ulid::new().to_string())
                .clone(),
            event_version: 1,
            timestamp: Some(prost_types::Timestamp {
                seconds: 1_776_000_000,
                nanos: 0,
            }),
            source: format!("arco-flow/{TENANT}/{WORKSPACE}"),
            idempotency_key: format!("cancel_req:{run_id}"),
            correlation_id: Some(run_id.to_string()),
            causation_id: None,
            event: Some(orchestration_event_envelope::Event::RunCancelRequested(
                RunCancelRequested {
                    run_id: run_id.to_string(),
                    reason: None,
                    requested_by: "client-placeholder".into(),
                },
            )),
        }],
    }
}

fn orchestration_failure_request(
    idempotency_key: &str,
    request_id: &str,
    run_id: &str,
) -> CommitOrchestrationBatchRequest {
    let _ = idempotency_key;
    let _ = request_id;
    CommitOrchestrationBatchRequest {
        events: vec![OrchestrationEventEnvelope {
            event_id: "01JTXORCH0000000000000000F1".to_string(),
            event_version: 1,
            timestamp: Some(prost_types::Timestamp {
                seconds: 1_776_000_100,
                nanos: 0,
            }),
            source: format!("arco-flow/{TENANT}/{WORKSPACE}"),
            idempotency_key: format!("event:{run_id}:task-finished"),
            correlation_id: Some(run_id.to_string()),
            causation_id: None,
            event: Some(orchestration_event_envelope::Event::TaskFinished(
                TaskFinished {
                    run_id: run_id.to_string(),
                    task_key: "extract".to_string(),
                    attempt: 1,
                    attempt_id: "attempt-01".to_string(),
                    worker_id: "arco_flow_automation_reconciler".to_string(),
                    outcome: TaskOutcome::Failed as i32,
                    callback_output: None,
                    error: Some(TaskError {
                        category: TaskErrorCategory::Unknown as i32,
                        message: "heartbeat timed out".to_string(),
                        detail: None,
                        retryable: None,
                    }),
                    metrics: None,
                    cancelled_during_phase: None,
                    asset_key: Some("default.raw.events".to_string()),
                    partition_key: None,
                    code_version: Some("git:test".to_string()),
                },
            )),
        }],
    }
}

fn root_request(
    idempotency_key: &str,
    request_id: &str,
    table_name: &str,
    run_id: &str,
) -> CommitRootTransactionRequest {
    CommitRootTransactionRequest {
        mutations: vec![
            DomainMutation {
                kind: catalog_request(idempotency_key, request_id, table_name)
                    .ddl
                    .map(domain_mutation::Kind::Catalog),
            },
            DomainMutation {
                kind: Some(domain_mutation::Kind::Orchestration(
                    OrchestrationBatchSpec {
                        events: orchestration_request(idempotency_key, request_id, run_id).events,
                    },
                )),
            },
        ],
    }
}

fn scoped_storage(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
    ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage")
}

async fn load_catalog_tx_exists(backend: Arc<dyn StorageBackend>, tx_id: &str) -> Result<bool> {
    let storage = scoped_storage(backend);
    match storage
        .get_raw(&ControlPlaneTxPaths::record(
            ControlPlaneTxDomain::Catalog,
            tx_id,
        ))
        .await
    {
        Ok(_) => Ok(true),
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

async fn spawn_grpc_client(
    backend: Arc<dyn StorageBackend>,
) -> Result<(
    ControlPlaneTransactionServiceClient<Channel>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
)> {
    let config = crate::config::Config {
        debug: true,
        ..Default::default()
    };
    spawn_grpc_client_with_config(config, backend).await
}

async fn spawn_grpc_client_with_config(
    config: crate::config::Config,
    backend: Arc<dyn StorageBackend>,
) -> Result<(
    ControlPlaneTransactionServiceClient<Channel>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
)> {
    spawn_grpc_client_with_state(AppState::new(config, backend)).await
}

async fn spawn_grpc_client_with_state(
    state: AppState,
) -> Result<(
    ControlPlaneTransactionServiceClient<Channel>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
)> {
    let grpc_service = service(Arc::new(state));

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let stream = TcpListenerStream::new(listener);
    let handle = tokio::spawn(async move {
        Server::builder()
            .add_service(grpc_service)
            .serve_with_incoming(stream)
            .await
    });

    let endpoint = Endpoint::from_shared(format!("http://{addr}"))?;
    let channel = endpoint.connect().await?;
    Ok((ControlPlaneTransactionServiceClient::new(channel), handle))
}

fn attach_transport_metadata<T>(
    request: T,
    tenant: &str,
    workspace: &str,
    idempotency_key: &str,
    request_id: &str,
) -> tonic::Request<T> {
    let mut request = attach_lookup_metadata(request, tenant, workspace, request_id);
    request.metadata_mut().insert(
        "idempotency-key",
        MetadataValue::try_from(idempotency_key).expect("idem metadata"),
    );
    request
}

fn attach_lookup_metadata<T>(
    request: T,
    tenant: &str,
    workspace: &str,
    request_id: &str,
) -> tonic::Request<T> {
    let mut request = tonic::Request::new(request);
    request.metadata_mut().insert(
        "x-tenant-id",
        MetadataValue::try_from(tenant).expect("tenant metadata"),
    );
    request.metadata_mut().insert(
        "x-workspace-id",
        MetadataValue::try_from(workspace).expect("workspace metadata"),
    );
    request
        .metadata_mut()
        .insert("x-user-id", MetadataValue::from_static(TEST_USER_ID));
    request.metadata_mut().insert(
        "x-request-id",
        MetadataValue::try_from(request_id).expect("request-id metadata"),
    );
    request
}

fn attach_transport_auth_metadata<T>(
    request: T,
    idempotency_key: &str,
    request_id: &str,
    authorization: &str,
) -> tonic::Request<T> {
    let mut request = tonic::Request::new(request);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(authorization).expect("authorization metadata"),
    );
    request.metadata_mut().insert(
        "idempotency-key",
        MetadataValue::try_from(idempotency_key).expect("idem metadata"),
    );
    request.metadata_mut().insert(
        "x-request-id",
        MetadataValue::try_from(request_id).expect("request-id metadata"),
    );
    request
}

fn make_test_jwt(tenant: &str, workspace: &str) -> Result<String> {
    #[derive(Debug, Serialize)]
    struct Claims<'a> {
        tenant: &'a str,
        workspace: &'a str,
        sub: &'a str,
        iss: &'a str,
        aud: &'a str,
        exp: u64,
    }

    let exp = SystemTime::now()
        .checked_add(Duration::from_hours(1))
        .context("compute JWT expiry")?
        .duration_since(UNIX_EPOCH)
        .context("system time before unix epoch")?
        .as_secs();
    let claims = Claims {
        tenant,
        workspace,
        sub: TEST_USER_ID,
        iss: TEST_JWT_ISSUER,
        aud: TEST_JWT_AUDIENCE,
        exp,
    };

    jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(TEST_JWT_SECRET.as_bytes()),
    )
    .context("encode JWT")
}

fn metadata_str<'a>(metadata: &'a tonic::metadata::MetadataMap, key: &str) -> Option<&'a str> {
    metadata.get(key).and_then(|value| value.to_str().ok())
}

#[tokio::test]
async fn grpc_apply_catalog_ddl_and_lookup_round_trip() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;
    let request = catalog_request("idem-grpc-cat-01", "req-grpc-cat-01", "grpc-analytics");

    let response = client
        .apply_catalog_ddl(attach_transport_metadata(
            request,
            TENANT,
            WORKSPACE,
            "idem-grpc-cat-01",
            "req-grpc-cat-01",
        ))
        .await?
        .into_inner();
    let receipt = response.receipt.context("grpc catalog receipt missing")?;

    assert!(load_catalog_tx_exists(backend, &receipt.tx_id).await?);

    let lookup = GetCatalogTransactionRequest {
        tx_id: receipt.tx_id.clone(),
    };
    let lookup = client
        .get_catalog_transaction(attach_lookup_metadata(
            lookup,
            TENANT,
            WORKSPACE,
            "req-grpc-cat-lookup-01",
        ))
        .await?
        .into_inner();
    let status = lookup.status.context("grpc catalog status missing")?;
    assert_eq!(status.status, TransactionStatus::Visible as i32);

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_apply_catalog_ddl_supports_create_catalog_and_rename_table() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    catalog_grants::seed_metastore_admin(&scoped_storage(backend.clone()), TEST_USER_ID).await?;
    let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;

    client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_create_catalog_request("idem-grpc-uc-cat-01", "req-grpc-uc-cat-01", "governed"),
            TENANT,
            WORKSPACE,
            "idem-grpc-uc-cat-01",
            "req-grpc-uc-cat-01",
        ))
        .await?;
    client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_create_schema_request(
                "idem-grpc-uc-schema-01",
                "req-grpc-uc-schema-01",
                "governed",
                "bronze",
            ),
            TENANT,
            WORKSPACE,
            "idem-grpc-uc-schema-01",
            "req-grpc-uc-schema-01",
        ))
        .await?;
    client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_register_table_request(
                "idem-grpc-uc-reg-01",
                "req-grpc-uc-reg-01",
                "governed",
                "bronze",
                "events",
            ),
            TENANT,
            WORKSPACE,
            "idem-grpc-uc-reg-01",
            "req-grpc-uc-reg-01",
        ))
        .await?;
    client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_rename_table_request(
                "idem-grpc-uc-rename-01",
                "req-grpc-uc-rename-01",
                "governed",
                "bronze",
                "events",
                "events_curated",
            ),
            TENANT,
            WORKSPACE,
            "idem-grpc-uc-rename-01",
            "req-grpc-uc-rename-01",
        ))
        .await?;

    let reader = CatalogReader::new(scoped_storage(backend));
    assert!(reader.get_catalog("governed").await?.is_some());
    assert!(
        reader
            .get_table_in_schema("governed", "bronze", "events")
            .await?
            .is_none()
    );
    assert!(
        reader
            .get_table_in_schema("governed", "bronze", "events_curated")
            .await?
            .is_some()
    );

    handle.abort();
    Ok(())
}

/// Creating a catalog or schema and renaming a table over gRPC: refused with
/// nothing written until the caller administers the metastore, then applied
/// under the same key. A location change is refused even then.
#[tokio::test]
async fn grpc_catalog_schema_and_rename_operations_need_their_grant() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    catalog_grants::seed_table_fixture(&storage, SCHEMA, TEST_USER_ID).await?;
    catalog_grants::register_table(&storage, SCHEMA, "events", TEST_USER_ID).await?;
    let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;
    let cases = || {
        [
            (
                "create_catalog_denied",
                catalog_create_catalog_request("", "", "governed"),
            ),
            (
                "create_schema_denied",
                catalog_create_schema_request("", "", "default", "bronze"),
            ),
            (
                "rename_table_denied",
                catalog_rename_table_request("", "", "default", SCHEMA, "events", "renamed"),
            ),
        ]
    };

    let before = catalog_grants::store_cut(&backend).await?;
    for (key, request) in cases() {
        let error = client
            .apply_catalog_ddl(attach_transport_metadata(
                request, TENANT, WORKSPACE, key, key,
            ))
            .await
            .expect_err("an operation without its grant is refused");
        assert_eq!(error.code(), Code::PermissionDenied, "{key}");
        assert!(error.message().starts_with(key), "{}", error.message());
    }
    assert_eq!(catalog_grants::store_cut(&backend).await?, before);

    let scope = arco_core::ControlPlaneScope::workspace_alias(TENANT, WORKSPACE)?;
    catalog_grants::grant(
        &storage,
        TEST_USER_ID,
        "MANAGE",
        ("METASTORE", scope.metastore_id()),
    )
    .await?;
    for (key, request) in cases() {
        client
            .apply_catalog_ddl(attach_transport_metadata(
                request, TENANT, WORKSPACE, key, key,
            ))
            .await
            .with_context(|| format!("{key} with its grant"))?;
    }

    let before = catalog_grants::store_cut(&backend).await?;
    let mut request = catalog_request("", "", "unused");
    request.ddl = Some(CatalogDdlOperation {
        op: Some(catalog_ddl_operation::Op::UpdateTable(UpdateTableOp {
            catalog: "default".to_string(),
            schema: SCHEMA.to_string(),
            table: "renamed".to_string(),
            description: None,
            location: Some("warehouse/elsewhere".to_string()),
            format: None,
        })),
    });
    let error = client
        .apply_catalog_ddl(attach_transport_metadata(
            request, TENANT, WORKSPACE, "move", "move",
        ))
        .await
        .expect_err("a location change is refused");
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(catalog_grants::store_cut(&backend).await?, before);

    handle.abort();
    Ok(())
}

/// Every table operation over gRPC, alone and as a root participant: refused
/// without a principal or grant, with only `SELECT` and after a revocation, with nothing written, then applied with the grant.
#[tokio::test]
async fn grpc_table_operations_need_their_grant() -> Result<()> {
    for root in [false, true] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = scoped_storage(backend.clone());
        catalog_grants::seed_table_fixture(&storage, SCHEMA, TEST_USER_ID).await?;
        let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;
        let existing =
            catalog_grants::register_table(&storage, SCHEMA, "existing", TEST_USER_ID).await?;
        let schema = catalog_grants::object_id(&storage, &format!("default.{SCHEMA}")).await?;
        for (name, op, privilege, object) in [
            (
                "register",
                catalog_request("", "", "created").ddl,
                "CREATE_TABLE",
                ("SCHEMA", schema.as_str()),
            ),
            (
                "update",
                Some(CatalogDdlOperation {
                    op: Some(catalog_ddl_operation::Op::UpdateTable(UpdateTableOp {
                        catalog: "default".to_string(),
                        schema: SCHEMA.to_string(),
                        table: "existing".to_string(),
                        description: Some("changed".to_string()),
                        location: None,
                        format: None,
                    })),
                }),
                "MANAGE",
                ("TABLE", existing.as_str()),
            ),
            (
                "drop",
                Some(CatalogDdlOperation {
                    op: Some(catalog_ddl_operation::Op::DropTable(DropTableOp {
                        catalog: "default".to_string(),
                        schema: SCHEMA.to_string(),
                        table: "existing".to_string(),
                    })),
                }),
                "MANAGE",
                ("TABLE", existing.as_str()),
            ),
        ] {
            let what = format!("{name} root={root}");
            // First without the grant, then after it is revoked. The drop
            // starts with the grant the update used.
            for revoked in [false, true] {
                if revoked {
                    let add = format!("add_{name}");
                    let revoke = format!("revoke_{name}");
                    catalog_grants::grant_again(&storage, TEST_USER_ID, privilege, object, &add)
                        .await?;
                    catalog_grants::revoke_again(
                        &storage,
                        TEST_USER_ID,
                        privilege,
                        object,
                        &revoke,
                    )
                    .await?;
                } else if name == "drop" {
                    catalog_grants::revoke(&storage, TEST_USER_ID, privilege, object).await?;
                }
                let before = catalog_grants::store_cut(&backend).await?;
                for user in [None, Some("stranger"), Some(TEST_USER_ID)] {
                    let refused = send_catalog(&mut client, root, op.clone(), name, user)
                        .await
                        .expect_err("refused without the grant");
                    assert_eq!(refused.code(), Code::PermissionDenied, "{what} {user:?}");
                }
                assert_eq!(
                    catalog_grants::store_cut(&backend).await?,
                    before,
                    "{what} wrote"
                );
            }
            catalog_grants::grant_again(&storage, TEST_USER_ID, privilege, object, name).await?;
            send_catalog(&mut client, root, op.clone(), name, Some(TEST_USER_ID)).await?;

            // The applied outcome is not replayed to an unauthorized caller.
            let applied = catalog_grants::store_cut(&backend).await?;
            for user in [None, Some("stranger")] {
                let refused = send_catalog(&mut client, root, op.clone(), name, user)
                    .await
                    .expect_err("unauthorized replay");
                assert_eq!(refused.code(), Code::PermissionDenied, "{what} {user:?}");
            }
            assert_eq!(catalog_grants::store_cut(&backend).await?, applied);
        }
        handle.abort();
    }
    Ok(())
}

fn update_orders() -> CatalogDdlOperation {
    CatalogDdlOperation {
        op: Some(catalog_ddl_operation::Op::UpdateTable(UpdateTableOp {
            catalog: "default".to_string(),
            schema: SCHEMA.to_string(),
            table: "orders".to_string(),
            description: Some("changed".to_string()),
            location: None,
            format: None,
        })),
    }
}

fn drop_orders() -> CatalogDdlOperation {
    CatalogDdlOperation {
        op: Some(catalog_ddl_operation::Op::DropTable(DropTableOp {
            catalog: "default".to_string(),
            schema: SCHEMA.to_string(),
            table: "orders".to_string(),
        })),
    }
}

/// The table is replaced after it was authorized and before the commit.
#[tokio::test]
async fn grpc_operations_do_not_apply_to_a_replacement_table() -> Result<()> {
    for root in [false, true] {
        for (key, op) in [("update", update_orders()), ("drop", drop_orders())] {
            let what = format!("{key} root={root}");
            let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
            let storage = scoped_storage(backend.clone());
            seed_catalog(&backend).await?;
            let original =
                catalog_grants::register_ungranted_table(&storage, SCHEMA, "orders").await?;
            let source = Arc::new(catalog_grants::ReplacingPermissions::new(
                backend.clone(),
                storage.clone(),
                SCHEMA,
                "orders",
            ));
            let config = crate::config::Config {
                debug: true,
                ..Default::default()
            };
            let mut state = AppState::new(config, backend.clone());
            state.catalog_permissions = source.clone();
            let (mut client, handle) = spawn_grpc_client_with_state(state).await?;

            let refused = send_catalog(&mut client, root, Some(op), key, Some(TEST_USER_ID))
                .await
                .expect_err("the authorized table is gone");
            assert_eq!(refused.code(), Code::FailedPrecondition, "{what}");
            assert_eq!(
                refused.message(),
                "table identity changed after authorization",
                "{what}"
            );
            let replacement = source.replacement().context("the table was replaced")?;
            assert_ne!(replacement, original, "{what}");
            let table = CatalogReader::new(storage)
                .get_table_in_schema("default", SCHEMA, "orders")
                .await?
                .context("replacement")?;
            assert_eq!(table.id, replacement, "{what}");
            assert_eq!(table.description, None, "{what}");
            handle.abort();
        }
    }
    Ok(())
}

/// Publishes every change, and while `lose_replies` is set reports a failure.
struct LossyCompactor {
    inner: Tier1Compactor,
    lose_replies: AtomicBool,
}

#[async_trait::async_trait]
impl SyncCompactor for LossyCompactor {
    async fn sync_compact(
        &self,
        request: SyncCompactRequest,
    ) -> arco_catalog::Result<SyncCompactResponse> {
        let response = SyncCompactor::sync_compact(&self.inner, request).await?;
        if self.lose_replies.load(Ordering::SeqCst) {
            return Err(CatalogError::Storage {
                message: "reply lost after publish".to_string(),
            });
        }
        Ok(response)
    }
}

/// The caller manages only the dropped table, so the retry must be authorized
/// on the table the first attempt recorded: the name no longer resolves.
#[tokio::test]
async fn grpc_drop_retry_succeeds_after_a_lost_reply() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    catalog_grants::seed_table_fixture(&storage, SCHEMA, TEST_USER_ID).await?;
    let table = catalog_grants::register_table(&storage, SCHEMA, "orders", TEST_USER_ID).await?;
    catalog_grants::grant(&storage, TEST_USER_ID, "MANAGE", ("TABLE", &table)).await?;
    let compactor = Arc::new(LossyCompactor {
        inner: Tier1Compactor::new(storage.clone()),
        lose_replies: AtomicBool::new(true),
    });
    let config = crate::config::Config {
        debug: true,
        ..Default::default()
    };
    let mut state = AppState::new(config, backend.clone());
    state.set_sync_compactor(compactor.clone());
    let (mut client, handle) = spawn_grpc_client_with_state(state).await?;

    send_catalog(
        &mut client,
        false,
        Some(drop_orders()),
        "drop",
        Some(TEST_USER_ID),
    )
    .await
    .expect_err("the reply is lost");
    let resolved = CatalogReader::new(storage.clone())
        .get_table_in_schema("default", SCHEMA, "orders")
        .await?;
    assert!(resolved.is_none(), "the drop was published");

    compactor.lose_replies.store(false, Ordering::SeqCst);
    let before = catalog_grants::store_cut(&backend).await?;
    // The refusal does not say that the key was used.
    for (user, reason) in [
        (None, "unauthenticated_principal"),
        (Some("stranger"), "authz_absence_of_allow"),
    ] {
        for root in [false, true] {
            for key in ["drop", "unused"] {
                let refused = send_catalog(&mut client, root, Some(drop_orders()), key, user)
                    .await
                    .expect_err("unauthorized retry");
                assert_eq!(refused.code(), Code::PermissionDenied, "{user:?} {key}");
                assert_eq!(refused.message(), format!("drop_table_denied:{reason}"));
            }
        }
    }
    assert_eq!(catalog_grants::store_cut(&backend).await?, before);

    let request = ApplyCatalogDdlRequest {
        ddl: Some(drop_orders()),
    };
    let mut receipts = Vec::new();
    for _ in 0..2 {
        let request = as_user(request.clone(), "drop", Some(TEST_USER_ID));
        let reply = client.apply_catalog_ddl(request).await?.into_inner();
        receipts.push(reply.receipt.context("drop receipt")?);
    }
    assert_eq!(receipts[0], receipts[1]);
    handle.abort();
    Ok(())
}

/// A key that was used on a table the caller may not manage gives the answer of a
/// key that the caller used themselves.
#[tokio::test]
async fn grpc_a_permitted_request_does_not_tell_whose_key_it_hit() -> Result<()> {
    const ADMIN: &str = "fixture-admin";
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = scoped_storage(backend.clone());
    catalog_grants::seed_table_fixture(&storage, SCHEMA, TEST_USER_ID).await?;
    catalog_grants::seed_metastore_admin(&storage, ADMIN).await?;
    catalog_grants::register_table(&storage, SCHEMA, "foreign", TEST_USER_ID).await?;
    let own = catalog_grants::register_table(&storage, SCHEMA, "own", TEST_USER_ID).await?;
    catalog_grants::grant(&storage, TEST_USER_ID, "MANAGE", ("TABLE", &own)).await?;
    let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;
    let update = |table: &str, text: &str| {
        Some(CatalogDdlOperation {
            op: Some(catalog_ddl_operation::Op::UpdateTable(UpdateTableOp {
                catalog: "default".to_string(),
                schema: SCHEMA.to_string(),
                table: table.to_string(),
                description: Some(text.to_string()),
                location: None,
                format: None,
            })),
        })
    };
    for root in [false, true] {
        let keys = [
            (format!("foreign-{root}"), "foreign", ADMIN),
            (format!("own-{root}"), "own", TEST_USER_ID),
        ];
        for (key, table, user) in &keys {
            send_catalog(&mut client, root, update(table, key), key, Some(user)).await?;
        }
        let before = catalog_grants::store_cut(&backend).await?;
        for (key, ..) in &keys {
            let again = update("own", "again");
            let refused = send_catalog(&mut client, root, again, key, Some(TEST_USER_ID))
                .await
                .expect_err("used key");
            assert_eq!(
                (refused.code(), refused.message()),
                (
                    Code::Aborted,
                    "Idempotency-Key already used with different request body"
                ),
                "{key}"
            );
        }
        assert_eq!(catalog_grants::store_cut(&backend).await?, before);
    }
    handle.abort();
    Ok(())
}

fn as_user<T>(message: T, key: &str, user: Option<&'static str>) -> tonic::Request<T> {
    let mut request = attach_transport_metadata(message, TENANT, WORKSPACE, key, key);
    request.metadata_mut().remove("x-user-id");
    if let Some(user) = user {
        request
            .metadata_mut()
            .insert("x-user-id", MetadataValue::from_static(user));
    }
    request
}

async fn send_catalog(
    client: &mut ControlPlaneTransactionServiceClient<Channel>,
    root: bool,
    ddl: Option<CatalogDdlOperation>,
    key: &str,
    user: Option<&'static str>,
) -> Result<(), tonic::Status> {
    if root {
        let request = CommitRootTransactionRequest {
            mutations: vec![DomainMutation {
                kind: ddl.map(domain_mutation::Kind::Catalog),
            }],
        };
        let request = as_user(request, key, user);
        client.commit_root_transaction(request).await.map(|_| ())
    } else {
        let request = ApplyCatalogDdlRequest { ddl };
        let request = as_user(request, key, user);
        client.apply_catalog_ddl(request).await.map(|_| ())
    }
}

#[tokio::test]
async fn grpc_commit_orchestration_batch_and_lookup_round_trip() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    transaction_runs::seed_runs(&storage, &["run-grpc-orch-01"]).await?;
    let (mut client, handle) = spawn_grpc_client(backend).await?;
    let request =
        orchestration_request("idem-grpc-orch-01", "req-grpc-orch-01", "run-grpc-orch-01");

    let response = client
        .commit_orchestration_batch(attach_transport_metadata(
            request,
            TENANT,
            WORKSPACE,
            "idem-grpc-orch-01",
            "req-grpc-orch-01",
        ))
        .await?
        .into_inner();
    let receipt = response
        .receipt
        .context("grpc orchestration receipt missing")?;
    assert_ne!(receipt.commit_id, receipt.revision_ulid);

    let lookup = GetOrchestrationTransactionRequest {
        tx_id: receipt.tx_id,
    };
    let lookup = client
        .get_orchestration_transaction(attach_lookup_metadata(
            lookup,
            TENANT,
            WORKSPACE,
            "req-grpc-orch-lookup-01",
        ))
        .await?
        .into_inner();
    let status = lookup.status.context("grpc orchestration status missing")?;
    assert_eq!(status.status, TransactionStatus::Visible as i32);

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_commit_orchestration_batch_rejects_task_finished_failure_events() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (mut client, handle) = spawn_grpc_client(backend).await?;
    let request = orchestration_failure_request(
        "idem-grpc-orch-failure-01",
        "req-grpc-orch-failure-01",
        "run-grpc-orch-failure-01",
    );

    let error = client
        .commit_orchestration_batch(attach_transport_metadata(
            request,
            TENANT,
            WORKSPACE,
            "idem-grpc-orch-failure-01",
            "req-grpc-orch-failure-01",
        ))
        .await
        .expect_err("task facts require callbacks");
    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(error.message().contains("TaskFinished"));

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_commit_root_transaction_and_lookup_round_trip() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE)?;
    transaction_runs::seed_runs(&storage, &["run-grpc-root-01"]).await?;
    let (mut client, handle) = spawn_grpc_client(backend).await?;
    let request = root_request(
        "idem-grpc-root-01",
        "req-grpc-root-01",
        "grpc-root-namespace",
        "run-grpc-root-01",
    );

    let response = client
        .commit_root_transaction(attach_transport_metadata(
            request,
            TENANT,
            WORKSPACE,
            "idem-grpc-root-01",
            "req-grpc-root-01",
        ))
        .await?
        .into_inner();
    let receipt = response.receipt.context("grpc root receipt missing")?;
    assert!(receipt.read_token.starts_with("root:"));
    assert_eq!(receipt.domain_commits.len(), 2);

    let lookup = GetRootTransactionRequest {
        tx_id: receipt.tx_id,
    };
    let lookup = client
        .get_root_transaction(attach_lookup_metadata(
            lookup,
            TENANT,
            WORKSPACE,
            "req-grpc-root-lookup-01",
        ))
        .await?
        .into_inner();
    let status = lookup.status.context("grpc root status missing")?;
    assert_eq!(status.status, TransactionStatus::Visible as i32);

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_commit_rpcs_reject_reserved_root_child_idempotency_keys() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;
    let catalog_child_key = "root:idem-grpc-squat-01:catalog";
    let orchestration_child_key = "root:idem-grpc-squat-01:orchestration";
    let nested_root_key = "root:idem-grpc-squat-01";

    let error = client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_request(catalog_child_key, "req-grpc-squat-01", "grpc-squat"),
            TENANT,
            WORKSPACE,
            catalog_child_key,
            "req-grpc-squat-01",
        ))
        .await
        .expect_err("a reserved root child key must be rejected on ApplyCatalogDdl");
    assert_eq!(error.code(), Code::InvalidArgument);

    let error = client
        .commit_orchestration_batch(attach_transport_metadata(
            orchestration_request(
                orchestration_child_key,
                "req-grpc-squat-02",
                "run-grpc-squat-01",
            ),
            TENANT,
            WORKSPACE,
            orchestration_child_key,
            "req-grpc-squat-02",
        ))
        .await
        .expect_err("a reserved root child key must be rejected on CommitOrchestrationBatch");
    assert_eq!(error.code(), Code::InvalidArgument);

    let error = client
        .commit_root_transaction(attach_transport_metadata(
            root_request(
                nested_root_key,
                "req-grpc-squat-03",
                "grpc-squat-root",
                "run-grpc-squat-02",
            ),
            TENANT,
            WORKSPACE,
            nested_root_key,
            "req-grpc-squat-03",
        ))
        .await
        .expect_err("a reserved root child key must be rejected on CommitRootTransaction");
    assert_eq!(error.code(), Code::InvalidArgument);

    let storage = scoped_storage(backend);
    for (domain, key) in [
        (ControlPlaneTxDomain::Catalog, catalog_child_key),
        (ControlPlaneTxDomain::Orchestration, orchestration_child_key),
        (ControlPlaneTxDomain::Root, nested_root_key),
    ] {
        assert!(
            storage
                .head_raw(&ControlPlaneTxPaths::idempotency(domain, key))
                .await?
                .is_none(),
            "a rejected caller key must not claim {key}"
        );
    }

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_applies_rate_limits_and_returns_request_metadata() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let config = crate::config::Config {
        debug: true,
        rate_limit: RateLimitConfig {
            enabled: true,
            default_requests_per_minute: 1,
            url_minting_requests_per_minute: 1,
            burst_size: 1,
            ..RateLimitConfig::default()
        },
        ..crate::config::Config::default()
    };
    let (mut client, handle) = spawn_grpc_client_with_config(config, backend).await?;

    let response = client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_request("idem-grpc-limit-01", "req-grpc-limit-01", "grpc-limit-01"),
            TENANT,
            WORKSPACE,
            "idem-grpc-limit-01",
            "req-grpc-limit-01",
        ))
        .await?;
    assert_eq!(
        metadata_str(response.metadata(), "x-request-id"),
        Some("req-grpc-limit-01")
    );
    assert_eq!(
        metadata_str(response.metadata(), "x-ratelimit-limit"),
        Some("1")
    );
    assert!(
        metadata_str(response.metadata(), "x-ratelimit-remaining").is_some(),
        "expected rate limit remaining metadata on success"
    );

    let error = client
        .apply_catalog_ddl(attach_transport_metadata(
            catalog_request("idem-grpc-limit-02", "req-grpc-limit-02", "grpc-limit-02"),
            TENANT,
            WORKSPACE,
            "idem-grpc-limit-02",
            "req-grpc-limit-02",
        ))
        .await
        .expect_err("second request should be rate limited");
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(
        metadata_str(error.metadata(), "x-request-id"),
        Some("req-grpc-limit-02")
    );
    assert_eq!(
        metadata_str(error.metadata(), "x-ratelimit-limit"),
        Some("1")
    );
    assert_eq!(
        metadata_str(error.metadata(), "x-ratelimit-remaining"),
        Some("0")
    );
    assert!(
        metadata_str(error.metadata(), "retry-after").is_some(),
        "expected retry-after metadata on rate limit errors"
    );

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_accepts_bearer_jwt_in_production_mode() -> Result<()> {
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let config = crate::config::Config {
        debug: false,
        posture: Posture::Private,
        jwt: crate::config::JwtConfig {
            hs256_secret: Some(TEST_JWT_SECRET.into()),
            issuer: Some(TEST_JWT_ISSUER.to_string()),
            audience: Some(TEST_JWT_AUDIENCE.to_string()),
            ..crate::config::JwtConfig::default()
        },
        ..crate::config::Config::default()
    };
    let (mut client, handle) = spawn_grpc_client_with_config(config, backend).await?;
    let jwt = make_test_jwt(TENANT, WORKSPACE)?;

    let response = client
        .apply_catalog_ddl(attach_transport_auth_metadata(
            catalog_request("idem-grpc-jwt-01", "req-grpc-jwt-01", "grpc-prod-auth"),
            "idem-grpc-jwt-01",
            "req-grpc-jwt-01",
            &format!("Bearer {jwt}"),
        ))
        .await?;
    let receipt = response
        .into_inner()
        .receipt
        .context("grpc JWT catalog receipt missing")?;
    assert!(!receipt.tx_id.is_empty());

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn grpc_disclosure_lookup_checks_current_grants() -> Result<()> {
    use arco_core::control_plane_transactions::ControlPlaneIdempotencyRecord;
    use arco_core::storage::WritePrecondition;
    for (root, domain) in [
        (false, ControlPlaneTxDomain::Catalog),
        (true, ControlPlaneTxDomain::Root),
    ] {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let storage = scoped_storage(backend.clone());
        catalog_grants::seed_table_fixture(&storage, SCHEMA, TEST_USER_ID).await?;
        catalog_grants::seed_metastore_admin(&storage, "admin").await?;
        let schema = catalog_grants::object_id(&storage, &format!("default.{SCHEMA}")).await?;
        let object = ("SCHEMA", schema.as_str());
        catalog_grants::grant(&storage, TEST_USER_ID, "CREATE_TABLE", object).await?;
        let (mut client, handle) = spawn_grpc_client(backend.clone()).await?;
        let ddl = catalog_request("", "", "created").ddl;
        send_catalog(&mut client, root, ddl, "lookup", Some(TEST_USER_ID)).await?;
        let path = ControlPlaneTxPaths::idempotency(domain, "lookup");
        let mut claim: ControlPlaneIdempotencyRecord =
            serde_json::from_slice(&storage.get_raw(&path).await?)?;
        let mut lookup = async |tx_id, user| {
            if root {
                let request = as_user(GetRootTransactionRequest { tx_id }, "lookup", user);
                client.get_root_transaction(request).await.map(|_| ())
            } else {
                let request = as_user(GetCatalogTransactionRequest { tx_id }, "lookup", user);
                client.get_catalog_transaction(request).await.map(|_| ())
            }
        };
        lookup(claim.tx_id.clone(), Some(TEST_USER_ID)).await?;
        let absent = ulid::Ulid::new().to_string();
        let missing = lookup(absent.clone(), Some(TEST_USER_ID))
            .await
            .expect_err("missing");
        assert_eq!(missing.code(), Code::NotFound);
        catalog_grants::revoke(&storage, TEST_USER_ID, "CREATE_TABLE", object).await?;
        for user in [Some(TEST_USER_ID), Some("stranger"), None] {
            assert_same_rpc_error(
                &lookup(claim.tx_id.clone(), user).await.expect_err("hidden"),
                &missing,
            );
        }
        for bad in catalog_grants::malformed_lookup_ids(&claim.tx_id) {
            assert_same_rpc_error(
                &lookup(bad, Some("admin")).await.expect_err("invalid"),
                &missing,
            );
        }
        for object in [&path, &ControlPlaneTxPaths::record(domain, &claim.tx_id)] {
            let saved = storage.get_raw(object).await?;
            storage
                .put_raw(
                    object,
                    bytes::Bytes::from_static(b"{"),
                    WritePrecondition::None,
                )
                .await?;
            assert_same_rpc_error(
                &lookup(claim.tx_id.clone(), Some(TEST_USER_ID))
                    .await
                    .expect_err("corrupt"),
                &missing,
            );
            storage
                .put_raw(object, saved, WritePrecondition::None)
                .await?;
        }
        claim.catalog_scope = None;
        storage
            .put_raw(
                &path,
                serde_json::to_vec(&claim)?.into(),
                WritePrecondition::None,
            )
            .await?;
        lookup(claim.tx_id.clone(), Some("admin")).await?;
        let legacy = lookup(claim.tx_id.clone(), Some(TEST_USER_ID))
            .await
            .expect_err("legacy");
        assert_same_rpc_error(&legacy, &missing);
        catalog_grants::damage_watermarks(&backend).await?;
        let unavailable = lookup(claim.tx_id.clone(), Some("admin"))
            .await
            .expect_err("outage");
        assert_eq!(unavailable.code(), Code::Unavailable);
        assert_same_rpc_error(
            &lookup(absent, Some("admin")).await.expect_err("outage"),
            &unavailable,
        );
        assert_same_rpc_error(
            &lookup(claim.tx_id, None).await.expect_err("no principal"),
            &missing,
        );
        handle.abort();
    }
    Ok(())
}

fn assert_same_rpc_error(actual: &tonic::Status, expected: &tonic::Status) {
    let response = |status: &tonic::Status| {
        let mut metadata = status.metadata().clone().into_headers();
        metadata.remove("date");
        (
            status.code(),
            status.message().to_string(),
            status.details().to_vec(),
            metadata,
        )
    };
    assert_eq!(response(actual), response(expected));
}

#[tokio::test]
async fn grpc_lookup_rejects_noncanonical_orchestration_ids() -> Result<()> {
    let (mut client, handle) = spawn_grpc_client(Arc::new(MemoryBackend::new())).await?;
    let mut lookup = async |tx_id| {
        client
            .get_orchestration_transaction(as_user(
                GetOrchestrationTransactionRequest { tx_id },
                "lookup",
                Some(TEST_USER_ID),
            ))
            .await
            .expect_err("missing")
    };
    let id = ulid::Ulid::new().to_string();
    let missing = lookup(id.clone()).await;
    assert_eq!(missing.code(), Code::NotFound);
    for invalid in catalog_grants::malformed_lookup_ids(&id) {
        assert_same_rpc_error(&lookup(invalid).await, &missing);
    }
    handle.abort();
    Ok(())
}

#[tokio::test]
async fn stale_mutation_keeps_the_permission_reason() -> Result<()> {
    use arco_catalog::authz::compiler::CompiledPermissionSet;
    struct Stale;
    #[async_trait::async_trait]
    impl arco_uc::permissions::CompiledPermissionSource for Stale {
        async fn compiled_permissions(
            &self,
            _: &str,
            _: &str,
        ) -> arco_catalog::Result<Arc<CompiledPermissionSet>> {
            Ok(Arc::new(CompiledPermissionSet::new(
                "event",
                "groups",
                false,
                vec![],
            )))
        }
    }
    let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    seed_catalog(&backend).await?;
    let mut state = AppState::new(
        crate::config::Config {
            debug: true,
            ..Default::default()
        },
        backend,
    );
    state.catalog_permissions = Arc::new(Stale);
    let (mut client, handle) = spawn_grpc_client_with_state(state).await?;
    let error = send_catalog(
        &mut client,
        false,
        Some(drop_orders()),
        "stale",
        Some(TEST_USER_ID),
    )
    .await
    .expect_err("stale");
    assert_eq!(error.message(), "drop_table_denied:authz_stale_projection");
    handle.abort();
    Ok(())
}
