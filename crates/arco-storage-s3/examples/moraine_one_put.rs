//! Opt-in loopback actor, not a catalog authority or production layout.

use std::sync::Arc;

use arco_core::ScopedStorage;
use arco_storage_s3::S3StorageBackend;

mod moraine;
use moraine::{Result, TENANT};

const BUCKET: &str = "moraine-loopback";

fn require_loopback() -> Result<()> {
    const ENV: [(&str, &str); 5] = [
        ("AWS_ACCESS_KEY_ID", "moraine-test"),
        ("AWS_SECRET_ACCESS_KEY", "moraine-test"),
        ("AWS_ALLOW_HTTP", "true"),
        ("AWS_REGION", "us-east-1"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];
    let endpoint = std::env::var("AWS_ENDPOINT")?;
    let port: u16 = endpoint
        .strip_prefix("http://127.0.0.1:")
        .ok_or("numeric loopback endpoint required")?
        .parse()?;
    if port == 0 || endpoint != format!("http://127.0.0.1:{port}") {
        return Err("numeric loopback endpoint with a nonzero port required".into());
    }
    for (name, value) in ENV {
        if std::env::var(name)? != value {
            return Err(format!("expected synthetic loopback setting for {name}").into());
        }
    }
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy().to_ascii_uppercase();
        if (name.starts_with("AWS_")
            && name != "AWS_ENDPOINT"
            && !ENV.iter().any(|(allowed, _)| name == *allowed))
            || matches!(name.as_str(), "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY")
        {
            return Err(format!("unexpected loopback setting {name}").into());
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    require_loopback()?;
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [command, workspace, rest @ ..] = args.as_slice() else {
        return Err("usage: moraine_one_put COMMAND WORKSPACE [KEY NAME DESCRIPTION]".into());
    };
    let storage = ScopedStorage::new(Arc::new(S3StorageBackend::new(BUCKET)?), TENANT, workspace)?;
    let outcome = Box::pin(moraine::operation(storage, workspace, command, rest)).await?;
    #[allow(
        clippy::print_stdout,
        reason = "the runner reads the actor's JSON outcome"
    )]
    {
        println!("{}", serde_json::to_string(&outcome)?);
    }
    Ok(())
}
