//! Bounded in-region diagnostic. Uses only an explicitly reserved qualification prefix.
use arco_catalog::WriteOptions;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::commit_records::{SchemaCommitContext, freeze_schema_commit};
use arco_catalog::catalog_authority::schema_point_txn::schema_fixture_rows;
use arco_core::{ControlPlaneScope, ScopedStorage, WritePrecondition, WriteResult};
use arco_incremental_catalog_probe::{Authority, Token};
use arco_storage_s3::S3StorageBackend;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
#[path = "support/commit.rs"]
mod commit;
#[path = "support/production.rs"]
mod production;
#[path = "support/put_paths.rs"]
mod put_paths;
#[path = "support/rename.rs"]
mod rename;
#[path = "support/rename_s3.rs"]
mod rename_s3;

type RevisionRecords = Vec<(String, Vec<u8>, Option<i64>)>;

static TARGET: OnceLock<(String, String)> = OnceLock::new();
static PHASE: Mutex<String> = Mutex::new(String::new());
static ACTIVE: Mutex<Option<(String, String, String, Instant)>> = Mutex::new(None);
static TRACE: Mutex<Vec<Value>> = Mutex::new(Vec::new());
fn admitted(method: &str, host: &str, path: &str, listing: Option<&str>) -> bool {
    TARGET.get().is_some_and(|(expected, root)| {
        admitted_target(expected, root, method, host, path, listing)
    })
}

fn admitted_target(
    expected: &str,
    root: &str,
    method: &str,
    host: &str,
    path: &str,
    listing: Option<&str>,
) -> bool {
    // S3 percent-encodes the equals signs in ScopedStorage authority prefixes.
    // Decode only that spelling; all other escapes remain rejected below.
    let path = path.replace("%3D", "=").replace("%3d", "=");
    host == expected
        && path.starts_with(root)
        && path.split('/').all(|segment| {
            segment != "."
                && segment != ".."
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.=".contains(&b))
        })
        && matches!(method, "GET" | "HEAD" | "PUT")
        && listing.is_none()
}
fn before(
    method: &str,
    host: &str,
    path: &str,
    listing: Option<&str>,
    if_match: bool,
    _if_none_match_star: bool,
) {
    if !admitted(method, host, path, listing) {
        eprintln!("request outside qualification scope");
        std::process::exit(2);
    }
    let phase = PHASE
        .lock()
        .unwrap_or_else(|_| std::process::exit(2))
        .clone();
    if method == "PUT" && path.ends_with("/head.json") && phase != "initialize" && !if_match {
        std::process::exit(2);
    }
    let mut active = ACTIVE.lock().unwrap_or_else(|_| std::process::exit(2));
    if active.is_some() {
        eprintln!("unexpected concurrent request");
        std::process::exit(2);
    }
    *active = Some((phase, method.into(), path.into(), Instant::now()));
}
fn after(method: &str, retry: usize, status: Option<u16>, deleted: bool) {
    let Some((phase, expected, path, start)) = ACTIVE
        .lock()
        .unwrap_or_else(|_| std::process::exit(2))
        .take()
    else {
        std::process::exit(2);
    };
    if method != expected || deleted {
        std::process::exit(2);
    }
    let lose = matches!(
        phase.as_str(),
        "maintenance-lost" | "checkpoint-lost" | "combined-lost"
    ) && method == "PUT"
        && path.ends_with("/head.json")
        && status == Some(200);
    TRACE.lock().unwrap_or_else(|_|std::process::exit(2)).push(json!({"phase":phase,"method":method,"path":path,"retry":retry,"status":status,"headers_ns":start.elapsed().as_nanos()}));
    if lose {
        use std::io::Write;
        emit(
            json!({"source_sha":option_env!("ARCO_INDEXED_BUILD_SHA").unwrap_or("unsealed"),"event":"selection-response-not-delivered","trace":*TRACE.lock().unwrap_or_else(|_|std::process::exit(2))}),
        );
        if std::io::stdout().flush().is_err() {
            std::process::exit(2);
        }
        std::process::exit(75);
    }
}
fn phase(value: &str) {
    *PHASE.lock().unwrap_or_else(|_| std::process::exit(2)) = value.into();
}
fn valid_prefix(prefix: &str) -> bool {
    prefix.starts_with("conformance/s3/moraine-one-put-arco-indexed-")
        && !prefix.ends_with('/')
        && prefix.split('/').all(|p| {
            !p.is_empty()
                && p != ".."
                && p != "."
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
}
fn emit(value: Value) {
    println!("{value}");
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let built = option_env!("ARCO_INDEXED_BUILD_SHA").ok_or("source build identity required")?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--build-id"] {
        emit(json!({"source_sha": built}));
        return Ok(());
    }
    if args == ["--rename-build-id"] {
        emit(
            json!({"source_sha":built,"rename_build_profile":option_env!("ARCO_INDEXED_BUILD_PROFILE"),"debug_assertions":cfg!(debug_assertions)}),
        );
        return Ok(());
    }
    let mode = args.first().ok_or("run/floor/verify required")?;
    let bucket = std::env::var("ARCO_Q_BUCKET")?;
    let prefix = std::env::var("ARCO_Q_PREFIX")?;
    if !valid_prefix(&prefix) || bucket.ends_with("--x-s3") {
        return Err("qualification target required".into());
    }
    let region = std::env::var("AWS_REGION")?;
    if region.is_empty()
        || !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || std::env::var("AWS_ENDPOINT")? != format!("https://s3.{region}.amazonaws.com")
    {
        return Err("exact regional endpoint required".into());
    }
    if std::env::vars().any(|(k, _)| k.to_ascii_lowercase().ends_with("proxy"))
        || std::env::var("AWS_ALLOW_HTTP").is_ok_and(|v| v == "true")
    {
        return Err("unexpected proxy/http environment".into());
    }
    for key in [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ] {
        if std::env::var(key)?.is_empty() {
            return Err("temporary credentials required".into());
        }
    }
    let rename_mode = matches!(mode.as_str(), "rename-run" | "rename-verify");
    let request_root = if rename_mode {
        format!("/{bucket}/{prefix}/tenant=moraine/workspace=rename-fixture/")
    } else {
        format!("/{bucket}/{prefix}/")
    };
    TARGET
        .set((format!("s3.{region}.amazonaws.com"), request_root))
        .map_err(|_| "duplicate target")?;
    if rename_mode {
        let read_only = mode == "rename-verify";
        let wire = if cfg!(debug_assertions)
            || option_env!("ARCO_INDEXED_BUILD_PROFILE") != Some("release")
        {
            rename_s3::trace(None, Some("release_actor_required"), read_only)
        } else {
            match rename_s3::run(&bucket, &prefix, mode, &args[1..]).await {
                Ok(wire) => wire,
                Err(_) => rename_s3::trace(None, Some("rename_setup_failed"), read_only),
            }
        };
        let complete = wire["complete"] == true;
        emit(json!({"source_sha": built, "mode": mode, "wire": wire}));
        return if complete {
            Ok(())
        } else {
            Err("rename HTTP trace has retries, errors, or missing responses".into())
        };
    }
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver { before, after })
        .map_err(|_| "duplicate observer")?;
    if mode == "paired-put-controls" {
        if args.len() > 2 {
            return Err("paired controls accept one optional payload JSON".into());
        }
        let sizes = put_paths::payload_sizes(args.get(1).map(String::as_str))?;
        use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
        let client = AmazonS3Builder::from_env()
            .with_bucket_name(&bucket)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?;
        let result = put_paths::run(&client, &prefix, sizes).await?;
        emit(
            json!({"source_sha":built,"mode":mode,"result":result,"trace":*TRACE.lock().map_err(|_|"trace lock")?}),
        );
        return Ok(());
    }
    let storage = ScopedStorage::new(
        Arc::new(S3StorageBackend::new(&bucket)?),
        "bench",
        "diagnostic",
    )?
    .with_storage_prefix(&prefix)?;
    if mode == "put-controls" {
        let mut groups = Vec::new();
        for size in [4096, 65536] {
            let mut bytes = vec![42; size];
            let cas_path = format!("controls/{size}/cas.bin");
            let overwrite_path = format!("controls/{size}/overwrite.bin");
            phase("controls-initialize");
            let WriteResult::Success { mut version } = storage
                .put_raw(
                    &cas_path,
                    bytes.clone().into(),
                    WritePrecondition::DoesNotExist,
                )
                .await?
            else {
                return Err("control prefix occupied".into());
            };
            storage
                .put_raw(
                    &overwrite_path,
                    bytes.clone().into(),
                    WritePrecondition::None,
                )
                .await?;
            let mut samples = [Vec::new(), Vec::new(), Vec::new()];
            let labels = ["overwrite", "create-only", "compare-and-swap"];
            for index in 0_u64..20 {
                bytes[..8].copy_from_slice(&index.to_be_bytes());
                // Rotate order to avoid always assigning drift to one mode.
                for step in 0..3 {
                    let operation = (index as usize + step) % 3;
                    phase(&format!("controls-{size}-{}", labels[operation]));
                    let (path, precondition) = match operation {
                        0 => (overwrite_path.clone(), WritePrecondition::None),
                        1 => (
                            format!("controls/{size}/create-{index}.bin"),
                            WritePrecondition::DoesNotExist,
                        ),
                        _ => (
                            cas_path.clone(),
                            WritePrecondition::MatchesVersion(version.clone()),
                        ),
                    };
                    let start = Instant::now();
                    let WriteResult::Success { version: next } = storage
                        .put_raw(&path, bytes.clone().into(), precondition)
                        .await?
                    else {
                        return Err("control precondition failed".into());
                    };
                    samples[operation].push(start.elapsed().as_nanos());
                    if operation == 2 {
                        version = next;
                    }
                }
            }
            for (operation, samples) in labels.iter().zip(samples) {
                groups.push(json!({"bytes":size,"operation":operation,"samples_ns":samples}));
            }
        }
        emit(
            json!({"source_sha":built,"mode":mode,"groups":groups,"trace":*TRACE.lock().map_err(|_|"trace lock")?}),
        );
        return Ok(());
    }
    if mode == "floor" {
        let mut groups = Vec::new();
        for size in [4096, 65536] {
            let mut bytes = vec![42; size];
            let path = format!("floor/{size}.bin");
            phase("floor-initialize");
            let WriteResult::Success { mut version, .. } = storage
                .put_raw(&path, bytes.clone().into(), WritePrecondition::DoesNotExist)
                .await?
            else {
                return Err("floor prefix occupied".into());
            };
            let mut samples = Vec::new();
            phase("floor-conditional-put");
            for index in 0_u64..20 {
                bytes[..8].copy_from_slice(&index.to_be_bytes());
                let start = Instant::now();
                let WriteResult::Success { version: next, .. } = storage
                    .put_raw(
                        &path,
                        bytes.clone().into(),
                        WritePrecondition::MatchesVersion(version),
                    )
                    .await?
                else {
                    return Err("floor CAS failed".into());
                };
                samples.push(start.elapsed().as_nanos());
                version = next;
            }
            groups.push(json!({"bytes":size,"samples_ns":samples}));
        }
        emit(
            json!({"source_sha":built,"mode":mode,"groups":groups,"trace":*TRACE.lock().map_err(|_|"trace lock")?}),
        );
        return Ok(());
    }
    let authority = Authority::new(storage.clone());
    if matches!(
        mode.as_str(),
        "maintenance-lost" | "checkpoint-lost" | "combined-lost"
    ) {
        phase(mode);
        if mode == "combined-lost" {
            authority.pack_with_checkpoint().await?;
        } else if mode == "checkpoint-lost" {
            authority.checkpoint().await?;
        } else {
            authority.consolidate().await?;
        }
        return Err("lost-response injection did not fire".into());
    }
    if matches!(
        mode.as_str(),
        "maintenance-race" | "checkpoint-race" | "combined-race"
    ) {
        let context = SchemaCommitContext::new(storage.clone());
        let mut command = production::command("rejected-race", None);
        command.id = "rejected-race-id";
        let request = freeze_schema_commit(
            command,
            WriteOptions::default()
                .with_idempotency_key("rejected-race")
                .with_caller(CatalogCaller::new(
                    "alice",
                    ControlPlaneScope::workspace_alias("bench", "diagnostic")?,
                    None,
                )),
        )?;
        phase("race-prepare");
        let pending = commit::prepare_cached(&authority, &context, &request).await?;
        let work = if mode == "combined-race" {
            phase("race-combined");
            authority.pack_with_checkpoint().await?
        } else if mode == "checkpoint-race" {
            phase("race-checkpoint");
            authority.checkpoint().await?
        } else {
            phase("race-consolidate");
            authority.consolidate().await?
        };
        phase("race-stale-publish");
        if !matches!(
            pending.publish().await,
            Err(arco_incremental_catalog_probe::Error::Conflict)
        ) {
            return Err("stale writer was not rejected".into());
        }
        emit(
            json!({"source_sha":built,"mode":mode,"stale_rejected":true,"maintenance_work":work,"trace":*TRACE.lock().map_err(|_|"trace lock")?}),
        );
        return Ok(());
    }
    if mode == "fault-seed" {
        let name = args.get(1).ok_or("fault seed name required")?;
        if !matches!(name.as_str(), "race-seed" | "lost-seed") {
            return Err("unsupported fault seed".into());
        }
        let mut command = production::command(name, None);
        command.id = name;
        let request = freeze_schema_commit(
            command,
            WriteOptions::default()
                .with_idempotency_key(name)
                .with_caller(CatalogCaller::new(
                    "alice",
                    ControlPlaneScope::workspace_alias("bench", "diagnostic")?,
                    None,
                )),
        )?;
        phase("fault-seed");
        let pending = commit::prepare_cached(
            &authority,
            &SchemaCommitContext::new(storage.clone()),
            &request,
        )
        .await?;
        let rows = pending.records.clone();
        let result = pending.publish().await?;
        emit(
            json!({"source_sha":built,"mode":mode,"token":result.token,"records":rows,"trace":*TRACE.lock().map_err(|_|"trace lock")?}),
        );
        return Ok(());
    }
    if matches!(
        mode.as_str(),
        "verify" | "verify-maintenance" | "verify-checkpoint"
    ) {
        let plan: Value = serde_json::from_str(&std::fs::read_to_string(
            args.get(1).ok_or("readback plan required")?,
        )?)?;
        phase("fresh-exact-read");
        let mut tokens: Vec<Token> = serde_json::from_value(plan["tokens"].clone())?;
        let mut records: Vec<RevisionRecords> = serde_json::from_value(plan["records"].clone())?;
        let expected_count = match mode.as_str() {
            "verify-checkpoint" => 48,
            "verify-maintenance" => 12,
            _ => 6,
        };
        if tokens.len() != records.len() || tokens.len() != expected_count {
            return Err("unexpected readback count".into());
        }
        let additional = plan
            .get("additional")
            .map(|v| v.as_array().ok_or("additional plan array"))
            .transpose()?;
        let additional_count = additional.map_or(0, Vec::len);
        if additional_count > 2 || (additional_count > 0 && mode != "verify-checkpoint") {
            return Err("additional revision count".into());
        }
        if let Some(additional) = additional {
            for entry in additional {
                tokens.push(serde_json::from_value(entry["token"].clone())?);
                records.push(serde_json::from_value(entry["records"].clone())?);
            }
        }
        for (token, rows) in tokens.iter().zip(&records) {
            if rows.len() != 4 {
                return Err("four records required".into());
            }
            for (key, expected, _) in rows {
                if authority.get_at(token, key).await?.0.as_deref() != Some(expected.as_slice()) {
                    return Err("fresh exact record mismatch".into());
                }
            }
        }
        let replayed = if mode == "verify-checkpoint" {
            phase("fresh-bound-replay");
            let responses: Vec<Vec<u8>> = serde_json::from_value(plan["responses"].clone())?;
            if responses.len() != expected_count {
                return Err("original response count".into());
            }
            let mut command = production::command("n00", None);
            command.id = "schema-00";
            let request = freeze_schema_commit(
                command,
                WriteOptions::default()
                    .with_idempotency_key("n00")
                    .with_caller(CatalogCaller::new(
                        "alice",
                        ControlPlaneScope::workspace_alias("bench", "diagnostic")?,
                        None,
                    )),
            )?;
            let result = commit::execute_cached(
                &authority,
                &SchemaCommitContext::new(storage.clone()),
                &request,
            )
            .await?;
            if !result.duplicate || result.token != tokens[0] || result.response != responses[0] {
                return Err("checkpoint original bound result mismatch".into());
            }
            true
        } else {
            false
        };
        // A separate validated HEAD cut, not the snapshot of earlier reads.
        phase("fresh-selection-witness");
        let (head_version, packs) = authority.selected_pack_paths().await?;
        emit(
            json!({"source_sha":built,"mode":mode,"verified_revisions":expected_count,"additional_revisions":additional_count,"replayed":replayed,"selected_head_version":head_version,"selected_packs":packs,"trace":*TRACE.lock().map_err(|_|"trace lock")?}),
        );
        return Ok(());
    }
    if mode != "run" {
        return Err("unsupported diagnostic mode".into());
    }
    let maintenance_successor = args.get(1).is_some_and(|arg| arg == "combined-successor");
    let combined = maintenance_successor || args.get(1).is_some_and(|arg| arg == "combined");
    let checkpoint = combined || args.get(1).is_some_and(|arg| arg == "checkpoint");
    let maintenance = checkpoint || args.get(1).is_some_and(|arg| arg == "maintenance");
    let count = if checkpoint {
        48
    } else if maintenance {
        12
    } else {
        6
    };
    let continued = maintenance || args.get(1).is_some_and(|arg| arg == "successor");
    let cached = match args.get(1).map(String::as_str) {
        Some(
            "cached" | "successor" | "maintenance" | "checkpoint" | "combined"
            | "combined-successor",
        ) => true,
        Some("uncached") => false,
        _ => return Err("cache mode required".into()),
    };
    phase("initialize");
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "diagnostic".into(),
            drain_attestation: "isolated fixture".into(),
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
    authority
        .initialize_rows_fixture(production::rows(&schema_fixture_rows(100)?))
        .await?;
    let context = SchemaCommitContext::new(storage.clone());
    let options = |key: &str| {
        WriteOptions::default()
            .with_idempotency_key(key)
            .with_caller(CatalogCaller::new(
                "alice",
                ControlPlaneScope::workspace_alias("bench", "diagnostic")
                    .unwrap_or_else(|_| std::process::exit(2)),
                None,
            ))
    };
    let seed = freeze_schema_commit(production::command("seed", None), options("seed"))?;
    phase("untimed-seed");
    let mut successor = None;
    if continued {
        successor = Some(
            commit::prepare_cached(&authority, &context, &seed)
                .await?
                .publish_successor()
                .await?
                .1,
        );
    } else if cached {
        commit::execute_cached(&authority, &context, &seed).await?;
    } else {
        commit::execute(&authority, &storage, &seed).await?;
    }
    let mut samples = Vec::new();
    let mut packs = Vec::new();
    let mut consolidations = Vec::new();
    let mut checkpoints = Vec::new();
    let mut tokens = Vec::new();
    let mut records = Vec::new();
    let mut responses = Vec::new();
    for index in 0..count {
        let name = format!("n{index:02}");
        let id = format!("schema-{index:02}");
        let mut command = production::command(&name, None);
        command.id = &id;
        let request = freeze_schema_commit(command, options(&name))?;
        phase(&format!("schema-{index:02}"));
        let cache_before = authority.cache_stats()?;
        let start = Instant::now();
        let pending = if let Some(previous) = successor.take() {
            commit::prepare_successor(&authority, &context, &request, previous).await?
        } else if cached {
            commit::prepare_cached(&authority, &context, &request).await?
        } else {
            commit::prepare(&authority, &storage, &request).await?
        };
        let rows = pending.records.clone();
        let result = if continued {
            let (result, next) = pending.publish_successor().await?;
            successor = Some(next);
            result
        } else {
            pending.publish().await?
        };
        let elapsed = start.elapsed().as_nanos();
        let used_successor = continued && result.work.head_reads == 0;
        let response: Value = serde_json::from_slice(&result.response)?;
        if result.duplicate || response["value"]["name"] != name {
            return Err("unexpected original result".into());
        }
        samples.push(json!({"name":name,"elapsed_ns":elapsed,"continued":used_successor,"index_work":result.work,"cache_before":cache_before,"cache_after":authority.cache_stats()?}));
        responses.push(result.response.clone());
        tokens.push(result.token);
        records.push(rows);
        if index % 2 == 1 {
            if maintenance && index >= 9 && !combined {
                if checkpoint {
                    phase(&format!("checkpoint-{index:02}"));
                    let cache_before = authority.cache_stats()?;
                    let start = Instant::now();
                    let work = authority.checkpoint().await?;
                    checkpoints.push(json!({"elapsed_ns":start.elapsed().as_nanos(),"work":work,"cache_before":cache_before,"cache_after":authority.cache_stats()?}));
                } else {
                    phase(&format!("consolidate-{index:02}"));
                    let start = Instant::now();
                    let work = authority.consolidate().await?;
                    consolidations
                        .push(json!({"elapsed_ns":start.elapsed().as_nanos(),"work":work}));
                }
            }
            phase(&format!("pack-{index:02}"));
            let cache_before = authority.cache_stats()?;
            let start = Instant::now();
            let work = if maintenance_successor {
                let (work, next) = authority.pack_with_checkpoint_successor().await?;
                successor = next;
                work
            } else if combined {
                authority.pack_with_checkpoint().await?
            } else {
                authority.pack().await?
            };
            if !maintenance_successor {
                successor = None;
            }
            packs.push(json!({"elapsed_ns":start.elapsed().as_nanos(),"work":work,"cache_before":cache_before,"cache_after":authority.cache_stats()?}));
        }
    }
    emit(
        json!({"source_sha":built,"mode":mode,"cache":cached,"continuation":continued,"combined":combined,"maintenance_successor":maintenance_successor,"base_schemas":100,"timed_commits":count,"samples":samples,"packing":packs,"consolidations":consolidations,"checkpoints":checkpoints,"tokens":tokens,"records":records,"responses":responses,"trace":*TRACE.lock().map_err(|_|"trace lock")?,"scope":"bounded diagnostic; no sustained maintenance or live policy qualification"}),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn target_guard_rejects_ordinary_or_traversing_prefixes() {
        for bad in [
            "production",
            "conformance/s3/moraine-one-put-old",
            "conformance/s3/moraine-one-put-arco-indexed-20261217-a/../escape",
        ] {
            assert!(!super::valid_prefix(bad));
        }
        assert!(super::valid_prefix(
            "conformance/s3/moraine-one-put-arco-indexed-20261217-abcd/case-01"
        ));
    }
}

#[cfg(test)]
mod http_guard_tests {
    #[test]
    fn guard_rejects_foreign_targets_listing_and_mutation_methods() {
        assert!(
            super::TARGET
                .set(("s3.test.amazonaws.com".into(), "/bucket/owned/".into()))
                .is_ok()
        );
        assert!(super::admitted(
            "PUT",
            "s3.test.amazonaws.com",
            "/bucket/owned/key",
            None
        ));
        assert!(super::admitted(
            "PUT",
            "s3.test.amazonaws.com",
            "/bucket/owned/tenant%3Dbench/workspace%3Ddiagnostic/floor/4096.bin",
            None
        ));
        for (method, host, path, listing) in [
            ("DELETE", "s3.test.amazonaws.com", "/bucket/owned/key", None),
            (
                "PUT",
                "s3.test.amazonaws.com",
                "/bucket/owned/../other",
                None,
            ),
            (
                "PUT",
                "s3.test.amazonaws.com",
                "/bucket/owned/./other",
                None,
            ),
            (
                "PUT",
                "s3.test.amazonaws.com",
                "/bucket/owned/%2e%2e/other",
                None,
            ),
            (
                "PUT",
                "s3.test.amazonaws.com",
                "/bucket/owned/%252e/other",
                None,
            ),
            ("PUT", "s3.test.amazonaws.com", "/bucket/owned/a%2fb", None),
            (
                "PUT",
                "s3.test.amazonaws.com",
                "/bucket/owned/a%253Db",
                None,
            ),
            ("GET", "other.example", "/bucket/owned/key", None),
            ("PUT", "s3.test.amazonaws.com", "/bucket/foreign/key", None),
            (
                "GET",
                "s3.test.amazonaws.com",
                "/bucket/owned/key",
                Some("foreign"),
            ),
        ] {
            assert!(!super::admitted(method, host, path, listing));
        }
    }
}
