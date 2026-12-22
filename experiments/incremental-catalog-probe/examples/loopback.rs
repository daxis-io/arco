//! Real S3-adapter actor restricted to the repository's localhost fixture.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
#[path = "support/commit.rs"]
mod commit;
#[path = "support/fold_cost.rs"]
mod fold_cost;
#[path = "support/production.rs"]
mod production;
#[path = "support/rename.rs"]
mod rename;
use arco_catalog::WriteOptions;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::commit_records::{SchemaCommitContext, freeze_schema_commit};
use arco_catalog::catalog_authority::schema_point_txn::{
    interpret_schema_fixture, schema_fixture_rows,
};
use arco_core::{ControlPlaneScope, storage::WritePrecondition};

use arco_core::ScopedStorage;
use arco_incremental_catalog_probe::{Authority, Outcome, Token};
use arco_storage_s3::S3StorageBackend;
use serde_json::{Value, json};

static RENAME_REQUESTS: AtomicUsize = AtomicUsize::new(0);

fn rename_measurement() -> rename::Measurement {
    rename::Measurement {
        attempt_end: RENAME_REQUESTS.load(Ordering::Relaxed),
        ..Default::default()
    }
}

fn outcome(value: Outcome) -> Value {
    json!({"token": value.token, "schema": value.schema, "duplicate": value.duplicate, "work": value.work})
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = std::env::var("AWS_ENDPOINT")?;
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .ok_or("localhost endpoint required")?;
    if port.parse::<u16>()? == 0 {
        return Err("nonzero localhost port required".into());
    }
    for (key, value) in std::env::vars() {
        if key.to_ascii_lowercase().ends_with("proxy")
            || (key.starts_with("AWS_")
                && !matches!(
                    key.as_str(),
                    "AWS_ENDPOINT"
                        | "AWS_ACCESS_KEY_ID"
                        | "AWS_SECRET_ACCESS_KEY"
                        | "AWS_ALLOW_HTTP"
                        | "AWS_REGION"
                        | "AWS_EC2_METADATA_DISABLED"
                ))
        {
            return Err(format!("unexpected client environment key: {key}").into());
        }
        if matches!(key.as_str(), "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY")
            && value != "moraine-test"
        {
            return Err("fixture credentials required".into());
        }
    }
    let mut args = std::env::args().skip(1);
    let requested = args.next().ok_or("command required")?;
    let framed = requested.starts_with("framed-");
    let command = requested.strip_prefix("framed-").unwrap_or(&requested);
    let workspace = args.next().ok_or("workspace required")?;
    let storage = ScopedStorage::new(
        Arc::new(S3StorageBackend::new("moraine-loopback")?),
        "moraine",
        &workspace,
    )?;
    let authority = if framed {
        Authority::new_framed_fixture(storage.clone())
    } else {
        Authority::new(storage.clone())
    };
    let value = match command {
        "rename-run" | "rename-verify" => {
            let arm = args.next().ok_or("rename arm required")?;
            let count = args.next().ok_or("rename count required")?.parse()?;
            let plan = args.next();
            object_store::QUALIFICATION_HTTP_OBSERVER
                .set(object_store::QualificationHttpObserver {
                    before: |method, host, _, listing, _, _| {
                        assert!(
                            host == "127.0.0.1"
                                && listing.is_none()
                                && matches!(method, "GET" | "HEAD" | "PUT")
                        );
                        RENAME_REQUESTS.fetch_add(1, Ordering::Relaxed);
                    },
                    after: |_, _, _, _| {},
                })
                .map_err(|_| "observer already set")?;
            rename::run(
                storage.clone(),
                &authority,
                command,
                &arm,
                count,
                plan.as_deref(),
                rename::Instrumentation {
                    measure: rename_measurement,
                    warm_read: false,
                },
            )
            .await?
        }

        "fold-run" | "fold-verify" => {
            fold_cost::run(storage.clone(), &workspace, command, args.next()).await?
        }
        "commit-initialize"
        | "cached-initialize"
        | "successor-initialize"
        | "combined-initialize" => {
            let marker = FormatCapabilityMarkerV1::new(
                storage.scope(),
                MarkerAttestation {
                    attested_by: "fixture".into(),
                    drain_attestation: "fixture-only".into(),
                    attested_at_ms: 1,
                },
            )?;
            storage
                .put_raw(
                    FORMAT_MARKER_PATH,
                    serde_json::to_vec(&marker)?.into(),
                    WritePrecondition::DoesNotExist,
                )
                .await?;
            json!({"token":authority.initialize_rows_fixture(production::rows(&schema_fixture_rows(100)?)).await?})
        }
        "commit-pair" | "cached-pair" | "successor-pair" => {
            let caller_scope = ControlPlaneScope::workspace_alias("moraine", &workspace)?;
            let options = |key: &str| {
                WriteOptions::default()
                    .with_idempotency_key(key)
                    .with_caller(CatalogCaller::new("alice", caller_scope.clone(), None))
            };
            let frozen =
                freeze_schema_commit(production::command("first", None), options("commit-first"))?;
            let context = SchemaCommitContext::new(storage.clone());
            let continued = command.starts_with("successor-");
            let cached = continued || command.starts_with("cached-");
            let pending = if cached {
                commit::prepare_cached(&authority, &context, &frozen).await?
            } else {
                commit::prepare(&authority, &storage, &frozen).await?
            };
            let records = pending.records.clone();
            let (cold, successor) = if continued {
                let (cold, successor) = pending.publish_successor().await?;
                (cold, Some(successor))
            } else {
                (pending.publish().await?, None)
            };
            let mut command = production::command("second", None);
            command.id = "second-commit-id";
            let next = freeze_schema_commit(command, options("commit-second"))?;
            let warm = if let Some(successor) = successor {
                commit::prepare_successor(&authority, &context, &next, successor)
                    .await?
                    .publish()
                    .await?
            } else if cached {
                commit::execute_cached(&authority, &context, &next).await?
            } else {
                commit::execute(&authority, &storage, &next).await?
            };
            let after_pack = if cached && !continued {
                authority.pack().await?;
                let mut command = production::command("after-pack", None);
                command.id = "after-pack-id";
                Some(
                    commit::execute_cached(
                        &authority,
                        &context,
                        &freeze_schema_commit(command, options("after-pack"))?,
                    )
                    .await?
                    .work,
                )
            } else {
                None
            };
            json!({"token":cold.token,"response":serde_json::from_slice::<Value>(&cold.response)?,"records":records,"cold":cold.work,"warm":warm.work,"after_pack":after_pack})
        }
        "combined-fill" => {
            let context = SchemaCommitContext::new(storage.clone());
            let options = |key: &str| {
                WriteOptions::default()
                    .with_idempotency_key(key)
                    .with_caller(CatalogCaller::new(
                        "alice",
                        ControlPlaneScope::workspace_alias("moraine", &workspace)
                            .unwrap_or_else(|_| std::process::exit(2)),
                        None,
                    ))
            };
            let first =
                freeze_schema_commit(production::command("first", None), options("commit-first"))?;
            let pending = commit::prepare_cached(&authority, &context, &first).await?;
            let records = pending.records.clone();
            let first = pending.publish().await?;
            authority.pack().await?;
            for i in 1..4 {
                let name = format!("filler-{i}");
                let mut command = production::command(&name, None);
                command.id = &name;
                commit::execute_cached(
                    &authority,
                    &context,
                    &freeze_schema_commit(command, options(&name))?,
                )
                .await?;
                authority.pack().await?;
            }
            let mut command = production::command("second", None);
            command.id = "second-commit-id";
            let pending = commit::prepare_cached(
                &authority,
                &context,
                &freeze_schema_commit(command, options("commit-second"))?,
            )
            .await?;
            let pending_records = pending.records.clone();
            let last = pending.publish().await?;
            json!({"token":first.token,"records":records,"pending_token":last.token,"pending_records":pending_records})
        }
        "combined-pack" => json!({"work":authority.pack_with_checkpoint().await?}),
        "combined-successor" => {
            let context = SchemaCommitContext::new(storage.clone());
            let options = |name: &str| {
                WriteOptions::default()
                    .with_idempotency_key(name)
                    .with_caller(CatalogCaller::new(
                        "alice",
                        ControlPlaneScope::workspace_alias("moraine", &workspace)
                            .unwrap_or_else(|_| std::process::exit(2)),
                        None,
                    ))
            };
            let mut command = production::command("before-maintenance", None);
            command.id = "before-maintenance";
            commit::execute_cached(
                &authority,
                &context,
                &freeze_schema_commit(command, options("before-maintenance"))?,
            )
            .await?;
            let (maintenance, next) = authority.pack_with_checkpoint_successor().await?;
            let mut command = production::command("after-maintenance", None);
            command.id = "after-maintenance";
            let pending = commit::prepare_successor(
                &authority,
                &context,
                &freeze_schema_commit(command, options("after-maintenance"))?,
                next.ok_or("maintenance continuation missing")?,
            )
            .await?;
            let records = pending.records.clone();
            let result = pending.publish().await?;
            json!({"maintenance":maintenance,"work":result.work,"token":result.token,"records":records})
        }
        "cached-checkpoint" => json!({"work":authority.checkpoint().await?}),
        "cached-consolidate" => json!({"work":authority.consolidate().await?}),
        "commit-pack" | "cached-pack" | "successor-pack" => json!({"work":authority.pack().await?}),
        "commit-verify" | "cached-verify" | "successor-verify" | "combined-verify" => {
            let token: Token = serde_json::from_str(&args.next().ok_or("token required")?)?;
            let records: Vec<(String, Vec<u8>, Option<i64>)> =
                serde_json::from_str(&args.next().ok_or("records required")?)?;
            if records.len() != 4 {
                return Err("four atomic records required".into());
            }
            for (key, expected, _) in records {
                if authority.get_at(&token, &key).await?.0.as_deref() != Some(expected.as_slice()) {
                    return Err("atomic record mismatch".into());
                }
            }
            if command == "combined-verify" {
                let token: Token =
                    serde_json::from_str(&args.next().ok_or("pending token required")?)?;
                let rows: Vec<(String, Vec<u8>, Option<i64>)> =
                    serde_json::from_str(&args.next().ok_or("pending rows required")?)?;
                if rows.len() != 4 {
                    return Err("four pending records required".into());
                }
                for (key, expected, _) in rows {
                    if authority.get_at(&token, &key).await?.0.as_deref()
                        != Some(expected.as_slice())
                    {
                        return Err("pending record mismatch".into());
                    }
                }
            }
            let options = WriteOptions::default()
                .with_idempotency_key("commit-first")
                .with_caller(CatalogCaller::new(
                    "alice",
                    ControlPlaneScope::workspace_alias("moraine", &workspace)?,
                    None,
                ));
            let frozen = freeze_schema_commit(production::command("first", None), options)?;
            let replay = if command.starts_with("cached-") || command == "combined-verify" {
                commit::execute_cached(
                    &authority,
                    &SchemaCommitContext::new(storage.clone()),
                    &frozen,
                )
                .await?
            } else {
                commit::execute(&authority, &storage, &frozen).await?
            };
            if !replay.duplicate || replay.token != token {
                return Err("original bound receipt token changed".into());
            }
            json!({"exact_four_records":true,"replayed":true,"response":serde_json::from_slice::<Value>(&replay.response)?})
        }
        "production-initialize" => {
            json!({"token": authority.initialize_rows_fixture(production::rows(&schema_fixture_rows(100)?)).await?})
        }
        "production-pair" => {
            let mut cold = production::Indexed::open(&authority).await?;
            let response = interpret_schema_fixture(
                &mut cold,
                production::command("first", Some("principal-id")),
            )
            .await?;
            let writes = cold.writes.clone();
            let (token, work) = cold.txn.publish().await?;
            let mut warm = production::Indexed::open(&authority).await?;
            let mut command = production::command("second", None);
            command.id = "schema-next-id";
            interpret_schema_fixture(&mut warm, command).await?;
            let (_, warm_work) = warm.txn.publish().await?;
            json!({"token":token,"response":serde_json::from_slice::<Value>(&response)?,"writes":writes,"cold":work,"warm":warm_work})
        }
        "production-pack" => json!({"work": authority.pack().await?}),
        "production-verify" => {
            let token: Token = serde_json::from_str(&args.next().ok_or("token required")?)?;
            let writes: Vec<(Vec<u8>, Vec<u8>)> =
                serde_json::from_str(&args.next().ok_or("writes required")?)?;
            if writes.len() != 2 {
                return Err("two production writes required".into());
            }
            for (key, expected) in writes {
                let (value, _) = authority.get_at(&token, &production::key(&key)).await?;
                if value.as_deref() != Some(expected.as_slice()) {
                    return Err("production exact read differs".into());
                }
            }
            json!({"exact_production_records":true})
        }
        "initialize" => json!({"token": authority.initialize_fixture("catalog", 100).await?}),
        "pair" => {
            let cold = authority
                .create_schema("catalog", "first", "request_1")
                .await?;
            let warm = authority
                .create_schema("catalog", "second", "request_2")
                .await?;
            json!({"cold": outcome(cold), "warm": outcome(warm)})
        }
        "pack" => json!({"work": authority.pack().await?}),
        "verify" => {
            let token: Token = serde_json::from_str(&args.next().ok_or("token required")?)?;
            let (row, work) = authority
                .get_at(&token, "schema/name/catalog/first")
                .await?;
            if row.is_none() {
                return Err("fresh exact read missing".into());
            }
            let duplicate = authority
                .create_schema("catalog", "first", "request_1")
                .await?;
            if !duplicate.duplicate || duplicate.token != token {
                return Err("original receipt changed".into());
            }
            let successor = authority
                .create_schema("catalog", "third", "request_3")
                .await?;
            json!({"read_work": work, "duplicate": outcome(duplicate), "successor": outcome(successor)})
        }
        _ => return Err("unknown command".into()),
    };
    println!("{}", json!({"status": "passed", "value": value}));
    Ok(())
}
