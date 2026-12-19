//! Narrow S3 lifecycle actor for the SlateDB writer comparison.

#![allow(
    clippy::print_stdout,
    reason = "the staging runner reads the actor's JSON outcome"
)]

use std::{
    env,
    sync::Arc,
    time::{Duration, Instant},
};

use moraine_slatedb_probe::{parse_arrival_trace, writer::SlateWriter};
use serde_json::{Value, json};
use slatedb::{config::Settings, object_store::ObjectStore};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const TENANT: &str = "moraine";

fn settings() -> Settings {
    let milliseconds = env::var("SLATEDB_FLUSH_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100);
    Settings {
        flush_interval: Some(Duration::from_millis(milliseconds)),
        compactor_options: None,
        garbage_collector_options: None,
        ..Settings::default()
    }
}

fn store(workspace: &str) -> Result<Arc<dyn ObjectStore>> {
    let bucket = env::var("MORAINE_BUCKET")?;
    let prefix = env::var("MORAINE_PREFIX")?;
    let scoped_prefix = format!("{prefix}/tenant={TENANT}/workspace={workspace}/slatedb-writer");
    let s3 = slatedb::object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()?;
    Ok(Arc::new(slatedb::object_store::prefix::PrefixStore::new(
        s3,
        scoped_prefix,
    )))
}

async fn run(workspace: &str, command: &str, args: &[String]) -> Result<Value> {
    let object_store = store(workspace)?;
    match (command, args) {
        ("slatedb-init", []) => {
            let writer =
                SlateWriter::open_with_settings("catalog", object_store, settings()).await?;
            writer.ensure_genesis().await?;
            writer.close().await?;
            Ok(json!({"status": "initialized"}))
        }
        ("slatedb-create", [table, request_id]) => {
            let receipt = SlateWriter::mutate_cold_with_settings(
                "catalog",
                object_store,
                request_id,
                table,
                settings(),
            )
            .await?;
            Ok(json!({
                "status": if receipt.duplicate { "replayed" } else { "applied" },
                "revision": receipt.revision,
                "duplicate": receipt.duplicate,
                "table": {"id": request_id, "name": table},
            }))
        }
        ("slatedb-batch", [count, key_prefix]) => {
            let count: usize = count.parse()?;
            if !(1..=256).contains(&count)
                || key_prefix.is_empty()
                || !key_prefix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err("invalid SlateDB batch arguments".into());
            }
            let writer =
                SlateWriter::open_with_settings("catalog", object_store, settings()).await?;
            writer.ensure_genesis().await?;
            let batch_started = Instant::now();
            let mut samples_us = Vec::with_capacity(count);
            let mut revision = 0;
            for index in 0..count {
                let started = Instant::now();
                let receipt = writer
                    .mutate(
                        &format!("{key_prefix}-request-{index:04}"),
                        &format!("{key_prefix}-{index:04}"),
                    )
                    .await?;
                revision = receipt.revision;
                samples_us.push(started.elapsed().as_secs_f64() * 1_000_000.0);
            }
            writer.close().await?;
            Ok(json!({
                "status": "batch_applied",
                "samples_us": samples_us,
                "batch_elapsed_us": batch_started.elapsed().as_secs_f64() * 1_000_000.0,
                "amortized_service_us_per_mutation":
                    batch_started.elapsed().as_secs_f64() * 1_000_000.0 / count as f64,
                "revision": revision,
            }))
        }
        ("slatedb-scheduled", args) if (2..=3).contains(&args.len()) => {
            let count: usize = args[0].parse()?;
            let key_prefix = &args[1];
            let arrival_trace = parse_arrival_trace(count, args.get(2).map(String::as_str))?;
            if !(1..=256).contains(&count)
                || key_prefix.is_empty()
                || !key_prefix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err("invalid scheduled SlateDB arguments".into());
            }
            let writer = Arc::new(
                SlateWriter::open_with_settings("catalog", object_store, settings()).await?,
            );
            writer.ensure_genesis().await?;
            let started = Instant::now();
            let release_at = tokio::time::Instant::now();
            let mut tasks = Vec::with_capacity(count);
            for (index, offset) in arrival_trace.iter().copied().enumerate() {
                let writer = writer.clone();
                let release_at = release_at + offset;
                let request_id = format!("{key_prefix}-request-{index:04}");
                let table_name = format!("{key_prefix}-{index:04}");
                tasks.push(tokio::spawn(async move {
                    tokio::time::sleep_until(release_at).await;
                    let request_started = Instant::now();
                    let receipt = writer
                        .mutate(&request_id, &table_name)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok::<_, String>((
                        index,
                        request_started.elapsed().as_secs_f64() * 1_000_000.0,
                        receipt,
                    ))
                }));
            }
            let mut samples_us = vec![0.0; count];
            let mut revisions = vec![0_u64; count];
            for task in tasks {
                let (index, elapsed_us, receipt) = task
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?
                    .map_err(std::io::Error::other)?;
                samples_us[index] = elapsed_us;
                revisions[index] = receipt.revision;
            }
            let writer = Arc::try_unwrap(writer)
                .map_err(|_| std::io::Error::other("scheduled SlateDB tasks still hold writer"))?;
            writer.close().await?;
            let batch_elapsed_us = started.elapsed().as_secs_f64() * 1_000_000.0;
            Ok(json!({
                "status": "scheduled_applied",
                "samples_us": samples_us,
                "batch_elapsed_us": batch_elapsed_us,
                "amortized_service_us_per_mutation": batch_elapsed_us / count as f64,
                "revisions": revisions,
            }))
        }
        ("slatedb-read", [table]) => {
            let writer =
                SlateWriter::open_with_settings("catalog", object_store, settings()).await?;
            let head = writer.head().await?;
            let value = writer.table_value(table).await?;
            writer.close().await?;
            Ok(json!({
                "status": "read",
                "head": head,
                "value": value.map(|bytes| String::from_utf8(bytes.to_vec())).transpose()?,
            }))
        }
        _ => Err("usage: slatedb_writer_s3 staging WORKSPACE COMMAND [args...]".into()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let (mode, workspace, command, rest) = match args.as_slice() {
        [mode, workspace, command, rest @ ..] if mode == "staging" => {
            (mode.as_str(), workspace.as_str(), command.as_str(), rest)
        }
        _ => return Err("usage: slatedb_writer_s3 staging WORKSPACE COMMAND [args...]".into()),
    };
    let _ = mode;
    match run(workspace, command, rest).await {
        Ok(value) => {
            println!("{}", serde_json::to_string(&value)?);
            Ok(())
        }
        Err(error) => {
            eprintln!("{error}");
            Err(error)
        }
    }
}
