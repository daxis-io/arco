//! Loopback/staging actor for the catalog-shaped bounded journal arm.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::{self, Write},
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use arco_catalog::{
    ControlCatalogAuthority, RegisterTableInSchemaRequest, StateScope, WriteOptions,
};
use arco_core::ScopedStorage;
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_storage_s3::S3StorageBackend;
use moraine_slatedb_probe::attached_writer::AttachedWalWriter;
use moraine_slatedb_probe::catalog_journal::CatalogJournalAuthority;
use moraine_slatedb_probe::journal::{
    Change, ObjectJournalAuthority, ObjectJournalGc, RevisionToken,
};
use moraine_slatedb_probe::parse_arrival_trace;
use moraine_slatedb_probe::sealed_wal::{
    SealedWalGc, SealedWalOwner, SealedWalReader, WalCommitResult, WalToken,
};
use serde_json::{Value, json};

const BUCKET: &str = "moraine-loopback";
const TENANT: &str = "moraine";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

static TRACE_SCOPE: OnceLock<(String, String)> = OnceLock::new();
static DROP_HEAD_ACK: AtomicBool = AtomicBool::new(false);

fn emit(value: &Value) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, value)?;
    writeln!(stdout)?;
    stdout.flush()
}

fn race_barrier(if_match: bool) {
    if !if_match {
        return;
    }
    let Ok(directory) = std::env::var("MORAINE_RACE_DIR") else {
        return;
    };
    let participant = std::env::var("MORAINE_RACE_PARTICIPANT").unwrap_or_default();
    let expected: usize = std::env::var("MORAINE_RACE_PARTICIPANTS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(2);
    if expected < 2
        || participant.is_empty()
        || !participant
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        let _ = emit(&json!({"error":"invalid race barrier configuration"}));
        std::process::exit(1);
    }
    let directory = PathBuf::from(directory);
    if fs::create_dir_all(&directory).is_err()
        || OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join(format!("{participant}.ready")))
            .is_err()
    {
        let _ = emit(&json!({"error":"race barrier setup failed"}));
        std::process::exit(1);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ready = fs::read_dir(&directory)
            .ok()
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok())
                    .filter(|entry| entry.file_name().to_string_lossy().ends_with(".ready"))
                    .count()
            })
            .unwrap_or(0);
        if ready >= expected {
            return;
        }
        if Instant::now() >= deadline {
            let _ = emit(&json!({"error":"race barrier timed out"}));
            std::process::exit(1);
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn check_trace_scope(method: &str, host: &str, path: &str, prefix: Option<&str>, if_match: bool) {
    let in_scope = TRACE_SCOPE.get().is_some_and(|(expected_host, root)| {
        if host != expected_host {
            return false;
        }
        if path.starts_with(root) {
            return true;
        }
        let Some((expected_path, expected_prefix)) = root
            .strip_prefix('/')
            .and_then(|value| value.split_once('/'))
        else {
            return false;
        };
        method == "GET"
            && path == format!("/{expected_path}")
            && prefix.is_some_and(|value| value.starts_with(&expected_prefix.replace("%3D", "=")))
    });
    if !in_scope || !matches!(method, "DELETE" | "GET" | "HEAD" | "PUT") {
        let _ = emit(&json!({"error":"request outside admitted scope"}));
        std::process::exit(1);
    }
    let head_put = method == "PUT" && if_match && path.ends_with("/journal/v2/head.json");
    if head_put && std::env::var("MORAINE_DROP_HEAD_ACK").as_deref() == Ok("1") {
        DROP_HEAD_ACK.store(true, Ordering::Release);
    }
    if head_put {
        race_barrier(true);
    }
}

fn observe_http(method: &str, retry: usize, status: Option<u16>, _delete_marker: bool) {
    let drop_ack = status == Some(200) && DROP_HEAD_ACK.swap(false, Ordering::AcqRel);
    if emit(&json!({
        "method": method,
        "retry": retry,
        "status": status,
    }))
    .is_err()
    {
        std::process::exit(1);
    }
    if drop_ack {
        std::process::exit(97);
    }
}

fn configure_trace(mode: &str, bucket: &str, prefix: Option<&str>, workspace: &str) -> Result<()> {
    if std::env::var("MORAINE_TRACE").as_deref() != Ok("1") {
        return Ok(());
    }
    let prefix = prefix.ok_or("request tracing requires a scoped storage prefix")?;
    let host = if mode == "staging" {
        format!("s3.{}.amazonaws.com", std::env::var("AWS_DEFAULT_REGION")?)
    } else {
        "127.0.0.1".to_string()
    };
    let root = format!("/{bucket}/{prefix}/tenant%3D{TENANT}/workspace%3D{workspace}/");
    TRACE_SCOPE
        .set((host, root))
        .map_err(|_| "duplicate trace scope")?;
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver {
            before: check_trace_scope,
            after: observe_http,
        })
        .map_err(|_| "duplicate HTTP observer")?;
    Ok(())
}

fn require_loopback() -> Result<()> {
    let endpoint = std::env::var("AWS_ENDPOINT")?;
    let port: u16 = endpoint
        .strip_prefix("http://127.0.0.1:")
        .ok_or("numeric loopback endpoint required")?
        .parse()?;
    if port == 0 || endpoint != format!("http://127.0.0.1:{port}") {
        return Err("numeric loopback endpoint with a nonzero port required".into());
    }
    for (name, expected) in [
        ("AWS_ACCESS_KEY_ID", "moraine-test"),
        ("AWS_SECRET_ACCESS_KEY", "moraine-test"),
        ("AWS_ALLOW_HTTP", "true"),
        ("AWS_REGION", "us-east-1"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ] {
        if std::env::var(name)? != expected {
            return Err(format!("expected synthetic loopback setting for {name}").into());
        }
    }
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy().to_ascii_uppercase();
        if (name.starts_with("AWS_")
            && name != "AWS_ENDPOINT"
            && !matches!(
                name.as_str(),
                "AWS_ACCESS_KEY_ID"
                    | "AWS_SECRET_ACCESS_KEY"
                    | "AWS_ALLOW_HTTP"
                    | "AWS_REGION"
                    | "AWS_EC2_METADATA_DISABLED"
            ))
            || matches!(name.as_str(), "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY")
        {
            return Err(format!("unexpected loopback setting {name}").into());
        }
    }
    Ok(())
}

fn target(mode: &str) -> Result<(String, Option<String>)> {
    if mode == "loopback" {
        require_loopback()?;
        return Ok((BUCKET.to_string(), None));
    }
    if mode != "staging" {
        return Err("expected loopback or staging mode".into());
    }
    let bucket = std::env::var("MORAINE_BUCKET")?;
    let prefix = std::env::var("MORAINE_PREFIX")?;
    if !prefix
        .rsplit('/')
        .next()
        .is_some_and(|name| name.starts_with("moraine-one-put-"))
        || prefix.split('/').any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
        || bucket.is_empty()
        || !bucket.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
        })
    {
        return Err("invalid staging bucket or run prefix".into());
    }
    if std::env::var("AWS_SESSION_TOKEN")?.is_empty()
        || std::env::var("AWS_CONFIG_FILE")? != "/dev/null"
        || std::env::var("AWS_SHARED_CREDENTIALS_FILE")? != "/dev/null"
        || std::env::var("AWS_EC2_METADATA_DISABLED")? != "true"
        || std::env::var("AWS_DEFAULT_REGION")?.is_empty()
        || std::env::var("AWS_ACCESS_KEY_ID")?.is_empty()
        || std::env::var("AWS_SECRET_ACCESS_KEY")?.is_empty()
    {
        return Err("runner-provided staging credentials and region required".into());
    }
    let region = std::env::var("AWS_DEFAULT_REGION")?;
    if let Ok(endpoint) = std::env::var("AWS_ENDPOINT")
        && endpoint != format!("https://s3.{region}.amazonaws.com")
    {
        return Err("staging endpoint must be the canonical regional AWS S3 endpoint".into());
    }
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy().to_ascii_uppercase();
        let allowed = matches!(
            name.as_str(),
            "AWS_DEFAULT_REGION"
                | "AWS_CONFIG_FILE"
                | "AWS_SHARED_CREDENTIALS_FILE"
                | "AWS_ACCESS_KEY_ID"
                | "AWS_SECRET_ACCESS_KEY"
                | "AWS_SESSION_TOKEN"
                | "AWS_EC2_METADATA_DISABLED"
                | "AWS_ENDPOINT"
                | "AWS_SERVER_SIDE_ENCRYPTION"
                | "AWS_SSE_KMS_KEY_ID"
                | "AWS_SSE_BUCKET_KEY_ENABLED"
                | "AWS_REQUEST_PAYER"
        );
        if (name.starts_with("AWS_") && !allowed)
            || matches!(name.as_str(), "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY")
        {
            return Err(format!("unexpected staging setting {name}").into());
        }
    }
    Ok((bucket, Some(prefix)))
}

fn token(revision: &str, witness: &str) -> Result<RevisionToken> {
    let bytes = hex::decode(witness)?;
    let witness: [u8; 32] = bytes
        .try_into()
        .map_err(|_| "journal witness must contain 32 bytes")?;
    Ok(RevisionToken {
        root: "catalog".to_string(),
        revision: revision.parse()?,
        witness,
    })
}

fn commit_value(
    status: &str,
    commit: &moraine_slatedb_probe::catalog_journal::CatalogCommit,
) -> Value {
    json!({
        "status": status,
        "duplicate": commit.duplicate,
        "revision": commit.token.revision,
        "witness": hex::encode(commit.token.witness),
        "table": commit.table,
    })
}

fn sealed_commit_value(status: &str, commit: &WalCommitResult) -> Value {
    json!({
        "status": status,
        "duplicate": commit.duplicate,
        "root": commit.token.root,
        "epoch": commit.token.epoch,
        "slot": commit.token.slot,
        "batch_index": commit.token.batch_index,
        "revision": commit.token.logical_revision,
        "digest": hex::encode(commit.token.digest),
    })
}

fn sealed_slot_path(epoch: &str, slot: &str) -> Result<String> {
    if epoch.is_empty()
        || !epoch
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err("invalid sealed WAL epoch".into());
    }
    let slot: u64 = slot.parse()?;
    Ok(format!("sealed-wal/v2/slots/{epoch}/{slot:020}.json"))
}

fn stock_table_request(name: &str) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.to_string(),
        description: Some(format!("loopback table {name}")),
        location: Some(format!("memory://loopback/{name}")),
        format: Some("delta".to_string()),
        table_type: Some("EXTERNAL".to_string()),
        properties: None,
        columns: Vec::new(),
    }
}

fn stock_table_value(table: &arco_catalog::Table) -> Value {
    json!({"id": table.id, "name": table.name})
}

async fn cleanup_candidates(storage: &ScopedStorage) -> Result<Value> {
    let head_path = "journal/v2/head.json";
    let before = storage
        .head_raw(head_path)
        .await?
        .ok_or("journal HEAD is missing")?;
    let head: Value = serde_json::from_slice(&storage.get_raw(head_path).await?)?;
    let after = storage
        .head_raw(head_path)
        .await?
        .ok_or("journal HEAD disappeared")?;
    if before.version != after.version || before.size != after.size {
        return Err("journal HEAD changed while inventory was being read".into());
    }
    let mut selected = BTreeSet::new();
    for pack in head["packs"]
        .as_array()
        .ok_or("journal HEAD packs must be an array")?
    {
        let object_id = pack["object_id"]
            .as_str()
            .ok_or("journal pack reference must contain object_id")?
            .to_owned();
        if !object_id.starts_with("journal/v2/packs/") || object_id.contains("..") {
            return Err("journal pack reference is outside the pack prefix".into());
        }
        selected.insert(object_id);
    }
    let candidates = storage
        .list_meta("journal/v2/packs/")
        .await?
        .into_iter()
        .filter(|meta| !selected.contains(meta.path.as_str()))
        .collect::<Vec<_>>();
    let final_head = storage
        .head_raw(head_path)
        .await?
        .ok_or("journal HEAD disappeared after inventory")?;
    if before.version != final_head.version || before.size != final_head.size {
        return Err("journal HEAD changed during pack inventory".into());
    }
    Ok(json!({
        "status": "cleanup_candidates",
        "head_version": before.version,
        "selected": selected,
        "candidates": candidates.iter().map(|meta| meta.path.as_str()).collect::<Vec<_>>(),
        "candidate_metadata": candidates.iter().map(|meta| json!({
            "path": meta.path.as_str(),
            "size": meta.size,
            "version": meta.version,
            "last_modified": meta.last_modified,
        })).collect::<Vec<_>>(),
    }))
}

async fn run(
    mode: &str,
    bucket: &str,
    prefix: Option<&str>,
    workspace: &str,
    command: &str,
    args: &[String],
) -> Result<Value> {
    configure_trace(mode, bucket, prefix, workspace)?;
    let mut storage =
        ScopedStorage::new(Arc::new(S3StorageBackend::new(bucket)?), TENANT, workspace)?;
    if let Some(prefix) = prefix {
        storage = storage.with_storage_prefix(prefix)?;
    }
    let journal =
        CatalogJournalAuthority::new(ObjectJournalAuthority::new(storage.clone(), "catalog", 8)?);
    let stock = ControlCatalogAuthority::new(
        storage.clone(),
        StateScope::new(TENANT, workspace, "catalog"),
    )?;
    match (command, args) {
        ("journal-init", []) => {
            journal.initialize().await?;
            Ok(json!({"status":"initialized"}))
        }
        ("journal-create", [schema, name, request_id]) => {
            let commit = journal.create_table(schema, name, request_id).await?;
            Ok(commit_value(
                if commit.duplicate {
                    "replayed"
                } else {
                    "applied"
                },
                &commit,
            ))
        }
        ("journal-rename", [schema, old_name, new_name, request_id]) => {
            let commit = journal
                .rename_table(schema, old_name, new_name, request_id)
                .await?;
            Ok(commit_value(
                if commit.duplicate {
                    "replayed"
                } else {
                    "applied"
                },
                &commit,
            ))
        }
        ("journal-read", [schema, revision, witness]) => {
            let token = token(revision, witness)?;
            Ok(json!({
                "status":"read",
                "value": journal.tables_at(&token, schema).await?,
            }))
        }
        ("sealed-init", []) => {
            SealedWalOwner::initialize(storage, "catalog").await?;
            Ok(json!({"status":"initialized"}))
        }
        ("sealed-append", [claim, request_id, key, value]) => {
            let mut owner = SealedWalOwner::attach(storage, "catalog", claim).await?;
            let commit = owner
                .append(
                    request_id,
                    vec![Change::Put {
                        key: key.to_string(),
                        value: value.as_bytes().to_vec().into(),
                    }],
                )
                .await?;
            let output = sealed_commit_value(
                if commit.duplicate {
                    "replayed"
                } else {
                    "applied"
                },
                &commit,
            );
            if std::env::var("MORAINE_DROP_WAL_ACK").as_deref() == Ok("1") {
                std::process::exit(97);
            }
            Ok(output)
        }
        ("sealed-batch", [claim, count, key_prefix]) => {
            let count: usize = count.parse()?;
            if !(1..=256).contains(&count)
                || key_prefix.is_empty()
                || !key_prefix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err("invalid sealed WAL batch arguments".into());
            }
            let mut owner = SealedWalOwner::attach(storage, "catalog", claim).await?;
            let requests = (0..count)
                .map(|index| {
                    (
                        format!("{key_prefix}-request-{index:04}"),
                        vec![Change::Put {
                            key: format!("catalog/{key_prefix}-{index:04}"),
                            value: format!("table-{key_prefix}-{index:04}")
                                .as_bytes()
                                .to_vec()
                                .into(),
                        }],
                    )
                })
                .collect();
            let started = Instant::now();
            let commits = owner.append_batch(requests).await?;
            let batch_elapsed_us = started.elapsed().as_secs_f64() * 1_000_000.0;
            Ok(json!({
                "status": "batch_applied",
                "batch_elapsed_us": batch_elapsed_us,
                "amortized_service_us_per_mutation": batch_elapsed_us / count as f64,
                "revision": commits.last().map(|commit| commit.token.logical_revision),
                "commits": commits,
            }))
        }
        ("sealed-scheduled", args) if (4..=5).contains(&args.len()) => {
            let claim = &args[0];
            let count: usize = args[1].parse()?;
            let key_prefix = &args[2];
            let flush_ms: u64 = args[3].parse()?;
            let arrival_trace = parse_arrival_trace(count, args.get(4).map(String::as_str))?;
            if !(1..=256).contains(&count)
                || flush_ms == 0
                || key_prefix.is_empty()
                || !key_prefix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err("invalid scheduled sealed WAL arguments".into());
            }
            let owner = SealedWalOwner::attach(storage, "catalog", claim).await?;
            let writer = std::sync::Arc::new(AttachedWalWriter::new(
                owner,
                count,
                Duration::from_millis(flush_ms),
                count,
            )?);
            let started = Instant::now();
            let release_at = tokio::time::Instant::now();
            let mut tasks = Vec::with_capacity(count);
            for (index, offset) in arrival_trace.iter().copied().enumerate() {
                let writer = writer.clone();
                let release_at = release_at + offset;
                let request_id = format!("{key_prefix}-request-{index:04}");
                let key = format!("catalog/{key_prefix}-{index:04}");
                let value = format!("table-{key_prefix}-{index:04}");
                tasks.push(tokio::spawn(async move {
                    tokio::time::sleep_until(release_at).await;
                    let request_started = Instant::now();
                    let commit = writer
                        .submit(
                            request_id,
                            vec![Change::Put {
                                key,
                                value: value.as_bytes().to_vec().into(),
                            }],
                        )
                        .await?;
                    Ok::<_, String>((
                        index,
                        request_started.elapsed().as_secs_f64() * 1_000_000.0,
                        commit,
                    ))
                }));
            }
            let mut samples_us = vec![0.0; count];
            let mut commits = vec![None; count];
            for task in tasks {
                let result = task
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                let (index, elapsed_us, commit) = result.map_err(std::io::Error::other)?;
                samples_us[index] = elapsed_us;
                commits[index] = Some(commit);
            }
            let writer = std::sync::Arc::try_unwrap(writer)
                .map_err(|_| std::io::Error::other("scheduled WAL tasks still hold writer"))?;
            writer.close().await.map_err(std::io::Error::other)?;
            let batch_elapsed_us = started.elapsed().as_secs_f64() * 1_000_000.0;
            Ok(json!({
                "status": "scheduled_applied",
                "samples_us": samples_us,
                "batch_elapsed_us": batch_elapsed_us,
                "amortized_service_us_per_mutation": batch_elapsed_us / count as f64,
                "revision": commits.last().and_then(|commit| commit.as_ref()).map(|commit| commit.token.logical_revision),
                "commits": commits.into_iter().flatten().collect::<Vec<_>>(),
            }))
        }
        ("sealed-read", [epoch, slot, batch_index, revision, digest]) => {
            let digest = hex::decode(digest)?;
            let digest: [u8; 32] = digest
                .try_into()
                .map_err(|_| "sealed WAL digest must contain 32 bytes")?;
            let token = WalToken {
                root: "catalog".to_string(),
                epoch: epoch.to_string(),
                slot: slot.parse()?,
                batch_index: batch_index.parse()?,
                logical_revision: revision.parse()?,
                digest,
            };
            let reader = SealedWalReader::new(storage, "catalog");
            let state = reader.read_at(&token).await?;
            let value = state
                .into_iter()
                .map(|(key, value)| {
                    Ok::<_, Box<dyn std::error::Error>>((key, String::from_utf8(value.to_vec())?))
                })
                .collect::<Result<BTreeMap<_, _>>>()?;
            Ok(json!({"status":"read", "value":value}))
        }
        ("sealed-read", [epoch, slot, revision, digest]) => {
            let digest = hex::decode(digest)?;
            let digest: [u8; 32] = digest
                .try_into()
                .map_err(|_| "sealed WAL digest must contain 32 bytes")?;
            let token = WalToken {
                root: "catalog".to_string(),
                epoch: epoch.to_string(),
                slot: slot.parse()?,
                batch_index: 0,
                logical_revision: revision.parse()?,
                digest,
            };
            let reader = SealedWalReader::new(storage, "catalog");
            let state = reader.read_at(&token).await?;
            let value = state
                .into_iter()
                .map(|(key, value)| {
                    Ok::<_, Box<dyn std::error::Error>>((key, String::from_utf8(value.to_vec())?))
                })
                .collect::<Result<BTreeMap<_, _>>>()?;
            Ok(json!({"status":"read", "value":value}))
        }
        ("sealed-stale-fence", []) => {
            let mut old = SealedWalOwner::attach(storage.clone(), "catalog", "stale-a").await?;
            old.append(
                "stale-seed",
                vec![Change::Put {
                    key: "stale-seed".to_string(),
                    value: "seed".as_bytes().to_vec().into(),
                }],
            )
            .await?;
            let _successor = SealedWalOwner::attach(storage, "catalog", "stale-b").await?;
            match old
                .append(
                    "stale-after",
                    vec![Change::Put {
                        key: "stale-after".to_string(),
                        value: "must-fail".as_bytes().to_vec().into(),
                    }],
                )
                .await
            {
                Err(moraine_slatedb_probe::ProbeError::CasConflict(_)) => {
                    Ok(json!({"status":"fenced"}))
                }
                Ok(_) => Err("stale writer unexpectedly appended after takeover".into()),
                Err(error) => Err(error.into()),
            }
        }
        ("sealed-same-head-race", []) => {
            let left = SealedWalOwner::prepare_attach(storage.clone(), "catalog", "race-a").await?;
            let right = SealedWalOwner::prepare_attach(storage, "catalog", "race-b").await?;
            let (left, right) = tokio::join!(left.publish(), right.publish());
            match (left, right) {
                (Ok(_), Err(moraine_slatedb_probe::ProbeError::CasConflict(_)))
                | (Err(moraine_slatedb_probe::ProbeError::CasConflict(_)), Ok(_)) => {
                    Ok(json!({"status":"one_claim_won"}))
                }
                (Ok(_), Ok(_)) => Err("both same-HEAD claims won".into()),
                (Err(left), Err(right)) => {
                    Err(format!("both claims failed: {left}; {right}").into())
                }
                (Err(left), Ok(_)) | (Ok(_), Err(left)) => Err(left.into()),
            }
        }
        ("sealed-gc-seed-orphan", [source_epoch, source_slot, orphan_epoch]) => {
            let source = sealed_slot_path(source_epoch, source_slot)?;
            let orphan = sealed_slot_path(orphan_epoch, "0")?;
            let bytes = storage.get_raw(&source).await?;
            match storage
                .put_raw(&orphan, bytes, WritePrecondition::DoesNotExist)
                .await?
            {
                WriteResult::Success { .. } => Ok(json!({"status":"orphan_seeded", "path":orphan})),
                WriteResult::PreconditionFailed { .. } => {
                    Err("sealed WAL orphan already exists".into())
                }
            }
        }
        ("sealed-gc-arm", []) => {
            let gc = SealedWalGc::new(storage.clone(), "catalog");
            let lease = gc.arm(gc.prepare().await?).await?;
            Ok(json!({
                "status": "gc_armed",
                "epoch": lease.epoch(),
                "candidate_count": lease.candidate_ids().len(),
            }))
        }
        ("sealed-gc-delete", [count]) => {
            let gc = SealedWalGc::new(storage.clone(), "catalog");
            let lease = gc
                .recover()
                .await?
                .ok_or("sealed WAL GC fence is not active")?;
            let candidates = lease.candidate_ids();
            let requested: usize = count.parse()?;
            let mut deleted = 0;
            for object_id in &candidates {
                if deleted >= requested {
                    break;
                }
                if storage.head_raw(object_id).await?.is_some() {
                    gc.delete_candidate(&lease, object_id).await?;
                    deleted += 1;
                }
            }
            let mut remaining = 0;
            for object_id in &candidates {
                if storage.head_raw(object_id).await?.is_some() {
                    remaining += 1;
                }
            }
            Ok(json!({
                "status": "gc_deleted",
                "epoch": lease.epoch(),
                "deleted": deleted,
                "remaining": remaining,
            }))
        }
        ("sealed-gc-release", []) => {
            let gc = SealedWalGc::new(storage, "catalog");
            let lease = gc
                .recover()
                .await?
                .ok_or("sealed WAL GC fence is not active")?;
            gc.release(lease).await?;
            Ok(json!({"status":"gc_released"}))
        }
        ("journal-pack", [count]) => {
            journal.pack(count.parse()?).await?;
            Ok(json!({"status":"packed"}))
        }
        ("journal-consolidate", []) => {
            journal.consolidate_packs().await?;
            Ok(json!({"status":"consolidated"}))
        }
        ("journal-cleanup-candidates", []) => cleanup_candidates(&storage).await,
        ("journal-gc-arm", []) => {
            let gc = ObjectJournalGc::new(storage.clone(), "catalog");
            let lease = gc.arm(gc.prepare().await?).await?;
            Ok(json!({
                "status": "gc_armed",
                "epoch": lease.epoch(),
                "candidate_count": lease.candidate_ids().len(),
            }))
        }
        ("journal-gc-delete", [count]) => {
            let gc = ObjectJournalGc::new(storage.clone(), "catalog");
            let lease = gc
                .recover()
                .await?
                .ok_or("journal GC fence is not active")?;
            let candidates = lease.candidate_ids();
            let requested: usize = count.parse()?;
            let mut deleted = 0;
            for object_id in &candidates {
                if deleted >= requested {
                    break;
                }
                if storage.head_raw(object_id).await?.is_some() {
                    gc.delete_candidate(&lease, object_id).await?;
                    deleted += 1;
                }
            }
            let mut remaining = 0;
            for object_id in &candidates {
                if storage.head_raw(object_id).await?.is_some() {
                    remaining += 1;
                }
            }
            Ok(json!({
                "status": "gc_deleted",
                "epoch": lease.epoch(),
                "deleted": deleted,
                "remaining": remaining,
            }))
        }
        ("journal-gc-release", []) => {
            let gc = ObjectJournalGc::new(storage.clone(), "catalog");
            let lease = gc
                .recover()
                .await?
                .ok_or("journal GC fence is not active")?;
            gc.release(lease).await?;
            Ok(json!({"status": "gc_released"}))
        }
        ("stock-init", []) => {
            stock
                .create_catalog("probe", None, WriteOptions::default())
                .await?;
            stock
                .create_schema("probe", "hot", None, WriteOptions::default())
                .await?;
            Ok(json!({"status":"initialized"}))
        }
        ("catalog-create", [schema, name, request_id]) => {
            let table = stock
                .register_table_in_schema(
                    "probe",
                    schema,
                    stock_table_request(name),
                    WriteOptions::with_idempotency(request_id),
                )
                .await?;
            Ok(json!({"status":"returned", "table": stock_table_value(&table)}))
        }
        ("catalog-rename", [schema, old_name, new_name, request_id]) => {
            let table = stock
                .rename_table(
                    "probe",
                    schema,
                    old_name,
                    new_name,
                    WriteOptions::with_idempotency(request_id),
                )
                .await?;
            Ok(json!({"status":"returned", "table": stock_table_value(&table)}))
        }
        _ => Err("usage: catalog_journal_s3 COMMAND WORKSPACE [args...]".into()),
    }
}

#[allow(
    clippy::print_stdout,
    reason = "the runner reads the actor JSON outcome"
)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let (mode, workspace, command, rest) = match args.first().map(String::as_str) {
        Some("loopback" | "staging") => (
            args[0].as_str(),
            args.get(1).ok_or("missing workspace")?,
            args.get(2).ok_or("missing command")?,
            args.get(3..).ok_or("missing command arguments")?,
        ),
        Some(_) => (
            "loopback",
            args.get(1).ok_or("missing workspace")?,
            &args[0],
            args.get(2..).ok_or("missing command arguments")?,
        ),
        None => return Err("usage: catalog_journal_s3 COMMAND WORKSPACE [args...]".into()),
    };
    let (bucket, prefix) = target(mode)?;
    match run(mode, &bucket, prefix.as_deref(), workspace, command, rest).await {
        Ok(outcome) => {
            emit(&outcome)?;
            Ok(())
        }
        Err(error) => {
            eprintln!("{error}");
            Err(error)
        }
    }
}
