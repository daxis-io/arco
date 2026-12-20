//! Binary boundary for offline ADR-045 planning.

use std::process::Command;

#[test]
fn authz_migrate_plan_dispatches_before_server_configuration_and_rejects_mutations()
-> std::io::Result<()> {
    let binary = env!("CARGO_BIN_EXE_arco-api");
    let help = Command::new(binary)
        .args(["authz-migrate", "--help"])
        .env_remove("ARCO_STORAGE_BUCKET")
        .output()?;
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("authz-migrate --plan"));
    let plan = Command::new(binary)
        .args([
            "authz-migrate",
            "--plan",
            "fixture",
            "ws",
            "--authority",
            "legacy",
        ])
        .env_remove("ARCO_STORAGE_BUCKET")
        .output()?;
    assert!(!plan.status.success());
    assert!(
        String::from_utf8_lossy(&plan.stderr).contains("planning requires ARCO_STORAGE_BUCKET")
    );
    assert!(plan.stdout.is_empty());
    for action in ["--apply", "--verify"] {
        let refused = Command::new(binary)
            .args([
                "authz-migrate",
                action,
                "fixture",
                "ws",
                "--authority",
                "legacy",
            ])
            .env_remove("ARCO_STORAGE_BUCKET")
            .output()?;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("only --plan is supported"));
    }
    Ok(())
}

#[cfg(feature = "aws")]
#[tokio::test]
#[allow(clippy::too_many_lines)] // Keep the fixture and binary invocation together.
async fn authz_migrate_binary_reports_unproven_storage_address_read_only() -> anyhow::Result<()> {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use arco_catalog::manifest::{CatalogDomainManifest, DomainManifestPointer};
    use arco_catalog::metastore::events::{
        ExternalLocationRecord, GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation,
        PrincipalKind, PrincipalRecord,
    };
    use arco_catalog::metastore::ledger::MetastoreLedger;
    use arco_core::storage::{MemoryBackend, WritePrecondition};
    use arco_core::{CatalogDomain, CatalogPaths, ControlPlaneScope, ScopedStorage};
    use axum::extract::{Path, State};
    use axum::http::{Method, StatusCode, header};
    use axum::response::IntoResponse;
    use axum::routing::any;

    let scope = ControlPlaneScope::new("fixture", "ws", "ws")?;
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), "fixture", "ws")?;
    let pointer = DomainManifestPointer::new(CatalogDomain::Catalog);
    for (path, payload) in [
        (
            pointer.manifest_path.clone(),
            serde_json::to_vec(&CatalogDomainManifest::new())?,
        ),
        (
            CatalogPaths::domain_manifest_pointer(CatalogDomain::Catalog),
            serde_json::to_vec(&pointer)?,
        ),
    ] {
        storage
            .put_raw(&path, payload.into(), WritePrecondition::DoesNotExist)
            .await?;
    }
    let ledger = MetastoreLedger::new(storage.clone())?;
    for (sequence, id, mutation) in [
        (
            1,
            "principal",
            MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: "principal".into(),
                principal_kind: PrincipalKind::User,
                name: "fixture user".into(),
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
        ),
        (
            2,
            "grant",
            MetastoreMutation::GrantUpserted(GrantRecord {
                grant_id: "grant".into(),
                object_id: "location-id".into(),
                object_type: "EXTERNAL_LOCATION".into(),
                principal_id: "principal".into(),
                privilege: "READ_FILES".into(),
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 2,
                properties: BTreeMap::new(),
                identity_cut: None,
            }),
        ),
        (
            3,
            "late-location",
            MetastoreMutation::ExternalLocationUpserted(ExternalLocationRecord {
                location_id: "location-id".into(),
                name: "location".into(),
                url: "s3://fixture/location".into(),
                credential_id: "credential".into(),
                owner: "operator".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
        ),
    ] {
        ledger
            .append_event(&MetastoreEvent::new_scoped(&scope, id, sequence, mutation))
            .await?;
    }

    // Serve only the list and object reads the binary needs from its S3 adapter.
    let writes = Arc::new(AtomicUsize::new(0));
    let mut listing = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
    for key in storage.list("ledger/metastore/").await? {
        let size = storage.get_raw(key.as_str()).await?.len();
        let physical = format!("{}/{}", storage.scope().prefix(), key.as_str());
        write!(
            listing,
            "<Contents><Key>{physical}</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>&quot;fixture&quot;</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>"
        )?;
    }
    listing.push_str("</ListBucketResult>");
    let app = axum::Router::new()
        .route(
            "/fixture",
            axum::routing::get(move || async move { listing }),
        )
        .route(
            "/fixture/{*key}",
            any(
                |State((storage, writes)): State<(ScopedStorage, Arc<AtomicUsize>)>,
                 method: Method,
                 Path(key): Path<String>| async move {
                    if method != Method::GET && method != Method::HEAD {
                        writes.fetch_add(1, Ordering::Relaxed);
                        return StatusCode::METHOD_NOT_ALLOWED.into_response();
                    }
                    let Some(path) = key
                        .strip_prefix(storage.scope().prefix().as_str())
                        .and_then(|tail| tail.strip_prefix('/'))
                    else {
                        return StatusCode::NOT_FOUND.into_response();
                    };
                    let Ok(bytes) = storage.get_raw(path).await else {
                        return StatusCode::NOT_FOUND.into_response();
                    };
                    let headers = [
                        (header::CONTENT_LENGTH, bytes.len().to_string()),
                        (header::ETAG, "\"fixture\"".into()),
                        (
                            header::LAST_MODIFIED,
                            "Thu, 01 Jan 2026 00:00:00 GMT".into(),
                        ),
                    ];
                    if method == Method::HEAD {
                        headers.into_response()
                    } else {
                        (headers, bytes).into_response()
                    }
                },
            ),
        )
        .with_state((storage, writes.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_arco-api"));
    command
        .kill_on_drop(true)
        .env_clear()
        .env("ARCO_STORAGE_BUCKET", "s3://fixture")
        .env("AWS_ENDPOINT_URL_S3", endpoint)
        .env("AWS_ALLOW_HTTP", "true")
        .env("AWS_ACCESS_KEY_ID", "fixture")
        .env("AWS_SECRET_ACCESS_KEY", "fixture")
        .env("AWS_REGION", "us-east-1")
        .args([
            "authz-migrate",
            "--plan",
            "fixture",
            "ws",
            "--authority",
            "legacy",
        ]);
    let result = tokio::time::timeout(Duration::from_secs(20), command.output()).await;
    server.abort();
    let output = result??;
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(writes.load(Ordering::Relaxed), 0);
    let report: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report.pointer("/plan/version"), Some(&serde_json::json!(2)));
    assert_eq!(
        report.pointer("/plan/direct_immutable_id_grants"),
        Some(&serde_json::json!([]))
    );
    let blockers = report
        .pointer("/plan/blockers")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("missing blockers"))?;
    assert!(
        blockers.iter().any(
            |row| row.get("grant_id").and_then(serde_json::Value::as_str) == Some("grant")
                && row.get("reason").and_then(serde_json::Value::as_str)
                    == Some("direct_id_admission_unproven")
        ),
        "{report}"
    );
    Ok(())
}
