//! Opt-in loopback actor, not a catalog authority or production layout.

use std::sync::Arc;

use arco_catalog::{
    Catalog, ControlCatalogAuthority, ControlMvpProjectionOutboxRecord, ControlMvpStateStore,
    StateScope, WriteOptions,
};
use arco_core::ScopedStorage;
use arco_storage_s3::S3StorageBackend;
use serde_json::{Value, json};

#[path = "moraine/inline.rs"]
mod inline;
mod moraine;
use moraine::{Result, TENANT};

const BUCKET: &str = "moraine-loopback";

fn catalog_value(catalog: &Catalog) -> Value {
    json!({
        "id": catalog.id, "name": catalog.name, "description": catalog.description,
        "created_at": catalog.created_at, "updated_at": catalog.updated_at,
        "properties": catalog.properties, "storage_root": catalog.storage_root,
        "owner_principal_id": catalog.owner_principal_id
    })
}

async fn keyed_create(
    authority: &ControlCatalogAuthority,
    key: &str,
    name: &str,
    description: &str,
) -> Result<Value> {
    let opts = WriteOptions::with_idempotency(key)
        .with_actor(format!("api:{TENANT}"))
        .with_request_id(ulid::Ulid::new().to_string());
    let result = authority
        .create_catalog(name, Some(description), opts)
        .await?;
    Ok(catalog_value(&result))
}

fn catalog_authority(storage: ScopedStorage, scope: StateScope) -> Result<ControlCatalogAuthority> {
    let authority = ControlCatalogAuthority::new(storage, scope)?
        .with_projection_notifier(Arc::new(moraine::NoDelivery));
    match std::env::var_os("ARCO_QUALIFY_ROLLING_CREATE") {
        None => Ok(authority),
        Some(value) if value == "1" => {
            Ok(authority.with_inline_catalog_fixture(Arc::new(inline::rolling::Rolling)))
        }
        _ => Err("expected ARCO_QUALIFY_ROLLING_CREATE=1".into()),
    }
}

async fn loopback_operation(
    storage: ScopedStorage,
    workspace: &str,
    command: &str,
    args: &[String],
) -> Result<Value> {
    let scope = StateScope::new(TENANT, workspace, "catalog");
    match (command, args) {
        (
            "catalog-create" | "stock-warm-create" | "stock-timed-create",
            [key, name, description],
        ) => {
            let authority = catalog_authority(storage, scope)?;
            if command == "stock-warm-create" {
                authority
                    .get_catalog("seed")
                    .await?
                    .ok_or("missing warm-up catalog")?;
            }
            let value = keyed_create(&authority, key, name, description).await?;
            Ok(json!({"status": "returned", "value": value}))
        }
        ("stock-get", [name]) => {
            let authority = catalog_authority(storage, scope)?;
            let catalog = authority.get_catalog(name).await?;
            Ok(json!({"status": "read", "value": catalog.as_ref().map(catalog_value)}))
        }
        ("stock-claim", []) => {
            let claimed = ControlMvpStateStore::new(storage, scope)?
                .claim_writer_authority()
                .await?;
            Ok(json!({"status": "claimed", "value": claimed.writer_epoch()}))
        }
        ("stock-intents", []) => {
            let records = ControlMvpStateStore::new(storage, scope)?
                .current_projection_outbox()
                .await?;
            let ids: Vec<_> = records
                .iter()
                .map(ControlMvpProjectionOutboxRecord::record_id)
                .collect();
            Ok(json!({"status": "read", "value": ids}))
        }
        _ => Ok(serde_json::to_value(
            Box::pin(moraine::operation(storage, workspace, command, args)).await?,
        )?),
    }
}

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
    // One render hour keeps stock age anchors outside the bounded retention experiment.
    let _render_clock = workspace
        .starts_with("inline-proof-retention-")
        .then(arco_core::test_inputs::FixedInputs::scoped);
    let started = std::time::Instant::now();
    let mut outcome = if command.starts_with("inline-") {
        Box::pin(inline::operation(storage, workspace, command, rest)).await?
    } else {
        Box::pin(loopback_operation(storage, workspace, command, rest)).await?
    };
    if command == "stock-timed-create" || command.starts_with("inline-") {
        outcome
            .as_object_mut()
            .ok_or("expected actor outcome")?
            .insert("elapsed_us".into(), json!(started.elapsed().as_micros()));
    }
    #[allow(
        clippy::print_stdout,
        reason = "the runner reads the actor's JSON outcome"
    )]
    {
        println!("{}", serde_json::to_string(&outcome)?);
    }
    Ok(())
}
