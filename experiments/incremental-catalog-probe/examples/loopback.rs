//! Real S3-adapter actor restricted to the repository's localhost fixture.

use std::sync::Arc;

use arco_core::ScopedStorage;
use arco_incremental_catalog_probe::{Authority, Outcome, Token};
use arco_storage_s3::S3StorageBackend;
use serde_json::{Value, json};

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
    let command = args.next().ok_or("command required")?;
    let workspace = args.next().ok_or("workspace required")?;
    let storage = ScopedStorage::new(
        Arc::new(S3StorageBackend::new("moraine-loopback")?),
        "moraine",
        &workspace,
    )?;
    let authority = Authority::new(storage);
    let value = match command.as_str() {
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
