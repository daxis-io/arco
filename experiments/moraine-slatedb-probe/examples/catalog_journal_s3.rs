//! Loopback/staging actor for the catalog-shaped bounded journal arm.

use std::{collections::BTreeSet, sync::Arc};

use arco_catalog::{
    ControlCatalogAuthority, RegisterTableInSchemaRequest, StateScope, WriteOptions,
};
use arco_core::ScopedStorage;
use arco_storage_s3::S3StorageBackend;
use moraine_slatedb_probe::catalog_journal::CatalogJournalAuthority;
use moraine_slatedb_probe::journal::{ObjectJournalAuthority, RevisionToken};
use serde_json::{Value, json};

const BUCKET: &str = "moraine-loopback";
const TENANT: &str = "moraine";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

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
    let head: Value = serde_json::from_slice(&storage.get_raw("journal/head.json").await?)?;
    let mut selected = BTreeSet::new();
    for pack in head["packs"]
        .as_array()
        .ok_or("journal HEAD packs must be an array")?
    {
        selected.insert(
            pack["object_id"]
                .as_str()
                .ok_or("journal pack reference must contain object_id")?
                .to_owned(),
        );
    }
    let mut candidates = Vec::new();
    for path in storage.list("journal/packs/").await? {
        if !selected.contains(path.as_str()) {
            candidates.push(path.to_string());
        }
    }
    Ok(json!({
        "status": "cleanup_candidates",
        "selected": selected,
        "candidates": candidates,
    }))
}

async fn run(workspace: &str, command: &str, args: &[String]) -> Result<Value> {
    let storage = ScopedStorage::new(Arc::new(S3StorageBackend::new(BUCKET)?), TENANT, workspace)?;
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
        ("journal-pack", [count]) => {
            journal.pack(count.parse()?).await?;
            Ok(json!({"status":"packed"}))
        }
        ("journal-cleanup-candidates", []) => cleanup_candidates(&storage).await,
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
    require_loopback()?;
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [command, workspace, rest @ ..] = args.as_slice() else {
        return Err("usage: catalog_journal_s3 COMMAND WORKSPACE [args...]".into());
    };
    let outcome = run(workspace, command, rest).await?;
    println!("{}", serde_json::to_string(&outcome)?);
    Ok(())
}
