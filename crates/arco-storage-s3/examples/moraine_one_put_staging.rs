//! Fresh process for one staging qualification operation.
use std::env;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arco_core::ScopedStorage;
use arco_storage_s3::S3StorageBackend;
use serde_json::{Value, json};

#[path = "moraine/combined.rs"]
mod combined;
#[path = "moraine/inline.rs"]
mod inline;
#[path = "moraine/keyed.rs"]
mod keyed;
mod moraine;
#[path = "moraine/paired.rs"]
mod paired;
#[path = "moraine/warm.rs"]
mod warm;
use keyed::keyed_create;
use moraine::{Result, TENANT};

fn emit(value: &Value) -> io::Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, value)?;
    writeln!(out)?;
    out.flush()
}

static SCOPE: OnceLock<(String, String)> = OnceLock::new();

static WARM_VERIFY: OnceLock<bool> = OnceLock::new();

fn check_scope(
    method: &str,
    host: &str,
    path: &str,
    prefix: Option<&str>,
    if_match: bool,
    _if_none_match_star: bool,
) {
    if let Some(command) = combined::COMMAND.get() {
        if combined::admit(command, method, host, path, prefix, if_match).is_err() {
            let _ = emit(&json!({"error":"combined request outside admitted scope"}));
            std::process::exit(1);
        }
        return;
    }
    if !matches!(method, "GET" | "HEAD" | "PUT")
        || !SCOPE
            .get()
            .is_some_and(|(expected, root)| host == expected && path.starts_with(root))
    {
        let _ = emit(&json!({"error":"request outside admitted scope"}));
        std::process::exit(1);
    }
    if let Some(verify) = WARM_VERIFY.get() {
        static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
        if (*verify && method == "PUT") || ATTEMPTS.fetch_add(1, Ordering::Relaxed) >= 192 {
            let _ = emit(&json!({"error":"warm actor request budget or method"}));
            std::process::exit(1);
        }
        if let Some((_, root)) = SCOPE.get()
            && emit(
                &json!({"dispatch":method,"object":path.strip_prefix(root).unwrap_or_default()}),
            )
            .is_err()
        {
            std::process::exit(1);
        }
    }
}

fn observe_http(method: &str, retry: usize, status: Option<u16>, delete_marker: bool) {
    static HEADS: AtomicU8 = AtomicU8::new(0);
    let row = if delete_marker && combined::COMMAND.get().is_some() {
        json!({"method": method, "retry": retry, "status": status, "delete_marker": true})
    } else {
        json!({"method": method, "retry": retry, "status": status})
    };
    if emit(&row).is_err() {
        std::process::exit(1);
    }
    match env::var("MORAINE_FAULT").as_deref() {
        Ok("lost") if method == "PUT" && status.is_some_and(|s| (200..300).contains(&s)) => {
            // The HTTP client received and recorded S3's reply. No adapter or caller sees it.
            std::process::exit(86);
        }
        Ok(side @ ("left" | "right"))
            if method == "HEAD"
                && status == Some(200)
                && HEADS.fetch_add(1, Ordering::SeqCst) == 1 =>
        {
            rendezvous(side).unwrap_or_else(|_| std::process::exit(1));
        }
        _ => {}
    }
}

fn rendezvous(side: &str) -> Result<()> {
    let peer = if side == "left" { "right" } else { "left" };
    std::fs::File::create_new(side)?;
    let start = Instant::now();
    while !std::path::Path::new(peer).try_exists()? {
        if start.elapsed() > Duration::from_secs(30) {
            return Err("race rendezvous timed out".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

fn target(mode: &str) -> Result<(String, String)> {
    let bucket = env::var("MORAINE_BUCKET")?;
    let prefix = env::var("MORAINE_PREFIX")?;
    if !prefix
        .rsplit('/')
        .next()
        .is_some_and(|name| name.starts_with("moraine-one-put-"))
        || prefix.split('/').any(|p| {
            p.is_empty()
                || !p
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
        || bucket.is_empty()
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
    {
        return Err("invalid bucket or run prefix".into());
    }
    let local = mode == "rehearsal";
    if local {
        let endpoint = env::var("AWS_ENDPOINT")?;
        let port: u16 = endpoint
            .strip_prefix("http://127.0.0.1:")
            .ok_or("expected loopback")?
            .parse()?;
        if port == 0
            || endpoint != format!("http://127.0.0.1:{port}")
            || bucket != "moraine-loopback"
            || env::var("AWS_ACCESS_KEY_ID")? != "moraine-test"
            || env::var("AWS_SECRET_ACCESS_KEY")? != "moraine-test"
            || env::var("AWS_ALLOW_HTTP")? != "true"
        {
            return Err("expected synthetic rehearsal configuration".into());
        }
    } else if mode != "staging"
        || env::var("AWS_SESSION_TOKEN")?.is_empty()
        || env::var("AWS_CONFIG_FILE")? != "/dev/null"
        || env::var("AWS_SHARED_CREDENTIALS_FILE")? != "/dev/null"
        || env::var("AWS_EC2_METADATA_DISABLED")? != "true"
    {
        return Err("staging or rehearsal mode required".into());
    }
    for (key, _) in env::vars_os() {
        let key = key.to_string_lossy().to_ascii_uppercase();
        let allowed = matches!(
            key.as_str(),
            "AWS_DEFAULT_REGION"
                | "AWS_CONFIG_FILE"
                | "AWS_SHARED_CREDENTIALS_FILE"
                | "AWS_ACCESS_KEY_ID"
                | "AWS_SECRET_ACCESS_KEY"
                | "AWS_EC2_METADATA_DISABLED"
                | "AWS_SERVER_SIDE_ENCRYPTION"
                | "AWS_SSE_KMS_KEY_ID"
                | "AWS_SSE_BUCKET_KEY_ENABLED"
                | "AWS_REQUEST_PAYER"
        ) || (!local && key == "AWS_SESSION_TOKEN")
            || (local && (key == "AWS_ENDPOINT" || key == "AWS_ALLOW_HTTP"));
        if (key.starts_with("AWS_") && !allowed)
            || matches!(key.as_str(), "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY")
        {
            return Err("unexpected client configuration".into());
        }
    }
    if env::var("AWS_ACCESS_KEY_ID")?.is_empty()
        || env::var("AWS_SECRET_ACCESS_KEY")?.is_empty()
        || env::var("AWS_DEFAULT_REGION")?.is_empty()
    {
        return Err("runner-provided AWS chain credentials and region required".into());
    }
    Ok((bucket, prefix))
}

async fn run() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let [mode, workspace, command, rest @ ..] = args.as_slice() else {
        return Err("expected mode, workspace, command".into());
    };
    let (bucket, prefix) = target(mode)?;
    let host = if mode == "rehearsal" {
        "127.0.0.1".into()
    } else {
        format!("s3.{}.amazonaws.com", env::var("AWS_DEFAULT_REGION")?)
    };
    let scope = format!("/{bucket}/{prefix}/tenant%3D{TENANT}/workspace%3D{workspace}/");
    SCOPE.set((host, scope)).map_err(|_| "duplicate scope")?;
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver {
            before: check_scope,
            after: observe_http,
        })
        .map_err(|_| "duplicate observer")?;
    let storage = ScopedStorage::new(Arc::new(S3StorageBackend::new(&bucket)?), TENANT, workspace)?
        .with_storage_prefix(&prefix)?;
    let start = Instant::now();
    if command.starts_with("paired-") {
        if mode != "rehearsal" || workspace != "catalog-paired-http" {
            return Err("paired measurement requires its dedicated loopback scope".into());
        }
        WARM_VERIFY
            .set(command == "paired-verify")
            .map_err(|_| "duplicate HTTP observer mode")?;
        let outcome = Box::pin(paired::run(storage, workspace, command, rest)).await?;
        return Ok(emit(&json!({"outcome":outcome}))?);
    }
    if command.starts_with("combined-") {
        let result = Box::pin(combined::run(storage, workspace, command, rest)).await?;
        return Ok(emit(&json!({"outcome":result}))?);
    }
    if matches!(
        command.as_str(),
        "warm-pair" | "warm-verify" | "warm-replay"
    ) {
        if !workspace.starts_with("inline-proof-retention-") {
            return Err("dedicated warm workspace required".into());
        }
        if command == "warm-replay" && mode != "rehearsal" {
            return Err("warm replay requires the loopback rehearsal".into());
        }
        WARM_VERIFY
            .set(command != "warm-pair")
            .map_err(|_| "duplicate warm actor")?;
        let outcome = if command == "warm-pair" {
            Box::pin(warm::pair(storage, workspace, rest)).await?
        } else if command == "warm-replay" {
            emit(&json!({"phase":"replay"}))?;
            Box::pin(warm::replay(storage, workspace, rest)).await?
        } else {
            emit(&json!({"phase":"verify"}))?;
            let [arm] = rest else {
                return Err("expected verification arm".into());
            };
            Box::pin(inline::verify_pair(&storage, workspace, arm)).await?
        };
        return Ok(emit(&json!({"outcome":outcome}))?);
    }
    if command == "inspect" {
        let image = storage.get_raw(moraine::OBJECT).await?;
        return Ok(emit(
            &json!({"image":serde_json::from_slice::<Value>(&image)?}),
        )?);
    }
    let outcome = Box::pin(moraine::operation(storage, workspace, command, rest)).await?;
    let elapsed_ns = start.elapsed().as_nanos();
    Ok(emit(&json!({"outcome":outcome, "elapsed_ns":elapsed_ns}))?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    if emit(&json!({"build_id":option_env!("ARCO_QUALIFICATION_BUILD_ID")})).is_err() {
        return std::process::ExitCode::FAILURE;
    }
    if env::args().nth(1).as_deref() == Some("--build-id") {
        return std::process::ExitCode::SUCCESS;
    }
    let _clock = env::args()
        .nth(3)
        .is_some_and(|command| {
            command.starts_with("paired-")
                || command.starts_with("combined-")
                || matches!(
                    command.as_str(),
                    "warm-pair" | "warm-verify" | "warm-replay"
                )
        })
        .then(arco_core::test_inputs::FixedInputs::scoped);
    match Box::pin(run()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            if env::args().nth(1).as_deref() == Some("rehearsal")
                && env::args()
                    .nth(3)
                    .is_some_and(|cmd| cmd.starts_with("paired-"))
                && target("rehearsal").is_ok()
            {
                let _ = emit(&json!({"error":error.to_string()}));
            } else {
                // Provider errors can contain URLs, headers or response bodies.
                let _ = emit(&json!({"error":"actor operation or configuration failed"}));
            }
            std::process::ExitCode::FAILURE
        }
    }
}
