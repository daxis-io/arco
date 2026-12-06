//! Opt-in loopback actor, not a catalog authority or production layout.

use std::collections::BTreeMap;
use std::sync::Arc;

use arco_catalog::{
    CatalogProjectionNotifier, ControlCatalogAuthority, ControlMvpStateStore, ProjectionIntentV1,
    StateScope, WriteOptions,
};
use arco_core::ScopedStorage;
use arco_core::authority_storage::{AuthorityWritePrecondition, ScopedAuthorityStore};
use arco_core::storage::WriteResult;
use arco_storage_s3::S3StorageBackend;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const BUCKET: &str = "moraine-loopback";
const TENANT: &str = "moraine";
const OBJECT: &str = "experiments/moraine-one-put.json";
const BYTE_CAP: usize = 4096;
const COUNT_CAP: usize = 2;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Serialize, Deserialize)]
struct Catalog {
    id: String,
    name: String,
    description: String,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    digest: String,
    result: Catalog,
}

#[derive(Serialize, Deserialize)]
struct Intent {
    action: Action,
    catalog_id: String,
}

#[derive(Default, Serialize, Deserialize)]
struct Image {
    sequence: u64,
    catalogs: BTreeMap<String, Catalog>,
    receipts: BTreeMap<String, Receipt>,
    outbox: BTreeMap<String, Intent>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Action {
    Create,
    Edit,
}

#[derive(Serialize)]
#[serde(tag = "status", content = "value", rename_all = "kebab-case")]
enum Outcome {
    Applied(Option<Catalog>),
    Replayed(Catalog),
    Returned(Catalog),
    Inspected(usize),
    KeyReuse,
    CountCap,
    ByteCap,
    NameConflict,
    Conflict,
    Unresolved,
}

async fn observe(store: &ScopedAuthorityStore) -> Result<Option<(Image, String)>> {
    let Some(before) = store.head(OBJECT).await? else {
        return Ok(None);
    };
    if before.size == 0 || before.size > BYTE_CAP as u64 {
        return Ok(None);
    }
    // The range bounds the read. A monotone, never-reset sequence prevents an ABA
    // of the complete image under this fixture's content ETags and writer rules.
    let bytes = store.get_range(OBJECT, 0..before.size).await?;
    let Some(after) = store.head(OBJECT).await? else {
        return Ok(None);
    };
    if before.version != after.version
        || before.size != after.size
        || bytes.len() as u64 != after.size
    {
        return Ok(None);
    }
    let image: Image = serde_json::from_slice(&bytes)?;
    if image.sequence != image.receipts.len() as u64
        || image.receipts.len() > COUNT_CAP
        || image.catalogs.len() > image.receipts.len()
        || image.receipts.keys().ne(image.outbox.keys())
    {
        return Ok(None);
    }
    Ok(Some((image, after.version)))
}

async fn put(
    store: &ScopedAuthorityStore,
    image: &Image,
    condition: AuthorityWritePrecondition,
    result: Option<Catalog>,
) -> Result<Outcome> {
    let bytes = serde_json::to_vec(image)?;
    if bytes.len() > BYTE_CAP {
        return Ok(Outcome::ByteCap);
    }
    // A transport error is not permission to submit again or infer absence.
    Ok(match store.put(OBJECT, bytes.into(), condition).await {
        Ok(WriteResult::Success { .. }) => Outcome::Applied(result),
        Ok(WriteResult::PreconditionFailed { .. }) => Outcome::Conflict,
        Err(_) => Outcome::Unresolved,
    })
}

async fn mutate(
    store: &ScopedAuthorityStore,
    action: Action,
    recover_only: bool,
    key: &str,
    name: &str,
    description: &str,
) -> Result<Outcome> {
    let digest = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(action, name, description))?)
    );
    let Ok(Some((mut image, version))) = observe(store).await else {
        return Ok(Outcome::Unresolved);
    };
    if let Some(receipt) = image.receipts.get(key) {
        return Ok(if receipt.digest == digest {
            Outcome::Replayed(receipt.result.clone())
        } else {
            Outcome::KeyReuse
        });
    }
    if recover_only {
        return Ok(Outcome::Unresolved);
    }
    // shortcut: no receipt or outbox GC, refuse new writes until a retention contract exists.
    if image.receipts.len() >= COUNT_CAP {
        return Ok(Outcome::CountCap);
    }
    let id = match (action, image.catalogs.get(name)) {
        (Action::Create, None) => ulid::Ulid::new().to_string(),
        (Action::Edit, Some(existing)) => existing.id.clone(),
        _ => return Ok(Outcome::NameConflict),
    };
    let result = Catalog {
        id: id.clone(),
        name: name.into(),
        description: description.into(),
    };
    image.sequence += 1;
    image.catalogs.insert(name.into(), result.clone());
    image.receipts.insert(
        key.into(),
        Receipt {
            digest,
            result: result.clone(),
        },
    );
    image.outbox.insert(
        key.into(),
        Intent {
            action,
            catalog_id: id,
        },
    );
    put(
        store,
        &image,
        AuthorityWritePrecondition::MatchesVersion(version),
        Some(result),
    )
    .await
}

// No downstream activity is in the measured authority path.
struct NoDelivery;
impl CatalogProjectionNotifier for NoDelivery {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

async fn stock(storage: ScopedStorage, workspace: &str, args: &[String]) -> Result<Outcome> {
    let scope = StateScope::new(TENANT, workspace, "catalog");
    let [key, name, description] = args else {
        let store = ControlMvpStateStore::new(storage, scope)?;
        return Ok(Outcome::Inspected(
            store.current_projection_outbox().await?.len(),
        ));
    };
    let catalog = ControlCatalogAuthority::new(storage, scope)?
        .with_projection_notifier(Arc::new(NoDelivery))
        .create_catalog(name, Some(description), WriteOptions::with_idempotency(key))
        .await?;
    Ok(Outcome::Returned(Catalog {
        id: catalog.id,
        name: catalog.name,
        description: catalog.description.ok_or("stock create lost description")?,
    }))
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
    let store = ScopedAuthorityStore::new(storage.clone().into());
    let outcome = match (command.as_str(), rest) {
        ("stock-create", [_, _, _]) | ("stock-outbox", []) => {
            stock(storage, workspace, rest).await?
        }
        ("bootstrap", []) => {
            put(
                &store,
                &Image::default(),
                AuthorityWritePrecondition::DoesNotExist,
                None,
            )
            .await?
        }
        ("create" | "edit" | "recover-create", [key, name, description]) => {
            let action = if command == "edit" {
                Action::Edit
            } else {
                Action::Create
            };
            mutate(
                &store,
                action,
                command == "recover-create",
                key,
                name,
                description,
            )
            .await?
        }
        _ => return Err("invalid loopback command or arguments".into()),
    };
    #[allow(
        clippy::print_stdout,
        reason = "the runner reads the actor's JSON outcome"
    )]
    {
        println!("{}", serde_json::to_string(&outcome)?);
    }
    Ok(())
}
