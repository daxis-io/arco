//! One activation winner can publish one create. Receipt lookup stays in the catalog authority.

use crate::TENANT;
use crate::inline::{self, Head};
use arco_catalog::catalog_authority::{InlineCatalogFixture, InlineCatalogPublication};
use arco_catalog::{CatalogError, ControlMvpPaths};
use arco_core::ScopedStorage;
use arco_core::scoped_storage::ScopedPath;
use arco_core::storage::{WritePrecondition, WriteResult};
use base64::{Engine, engine::general_purpose::STANDARD};

pub struct Rolling;

struct Publication {
    provider: ScopedStorage,
    memory: ScopedStorage,
    stock_version: String,
    activation: Head,
    before: Vec<ScopedPath>,
}

fn invalid(error: impl std::fmt::Display) -> CatalogError {
    CatalogError::InvariantViolation {
        message: error.to_string(),
    }
}

fn encode(head: &Head) -> arco_catalog::Result<bytes::Bytes> {
    let bytes = serde_json::to_vec(head).map_err(invalid)?;
    if bytes.len() > inline::CAP {
        return Err(invalid("HEAD byte cap"));
    }
    Ok(bytes.into())
}

async fn replace(
    storage: &ScopedStorage,
    bytes: bytes::Bytes,
    version: String,
) -> arco_catalog::Result<String> {
    match storage
        .put_raw(
            inline::HEAD,
            bytes,
            WritePrecondition::MatchesVersion(version),
        )
        .await
    {
        Ok(WriteResult::Success { version }) if !version.is_empty() => Ok(version),
        Ok(WriteResult::PreconditionFailed { .. }) => Err(CatalogError::CasFailed {
            message: "conditional inline HEAD lost".into(),
        }),
        result => Err(CatalogError::AmbiguousAuthorityOutcome {
            message: format!("conditional inline HEAD unacknowledged: {result:?}"),
        }),
    }
}

#[async_trait::async_trait]
impl InlineCatalogFixture for Rolling {
    async fn open(
        &self,
        storage: &ScopedStorage,
        activate: bool,
    ) -> arco_catalog::Result<(ScopedStorage, Option<Box<dyn InlineCatalogPublication>>)> {
        let workspace = storage.workspace_id();
        if storage.tenant_id() != TENANT || !workspace.starts_with("inline-proof-rolling-") {
            return Err(invalid("dedicated rolling fixture required"));
        }
        let (value, meta) = inline::pin_image(storage).await.map_err(invalid)?;
        let stock = value
            .get("format_version")
            .and_then(serde_json::Value::as_u64)
            == Some(9);
        let head = if stock {
            Head {
                format_version: inline::VERSION,
                pointer: value,
                inline: std::collections::BTreeMap::new(),
            }
        } else {
            serde_json::from_value(value).map_err(invalid)?
        };
        let cut = inline::open_cut(storage, workspace, head.clone())
            .await
            .map_err(invalid)?;
        let memory = cut.memory;
        let publisher: Option<Box<dyn InlineCatalogPublication>> = if stock && activate {
            if inline::sequence(&head.pointer).map_err(invalid)? >= 3 {
                return Err(invalid("create would exceed the three-revision fixture"));
            }
            let before = memory
                .list(&ControlMvpPaths::new("catalog").base_prefix())
                .await?;
            Some(Box::new(Publication {
                provider: storage.clone(),
                memory: memory.clone(),
                stock_version: meta.version,
                activation: head,
                before,
            }))
        } else {
            None
        };
        Ok((memory, publisher))
    }
}

#[async_trait::async_trait]
impl InlineCatalogPublication for Publication {
    async fn publish(self: Box<Self>) -> arco_catalog::Result<()> {
        let objects = inline::candidate_objects(&self.memory, &self.before)
            .await
            .map_err(invalid)?;
        let pointer =
            serde_json::from_slice(&self.memory.get_raw(inline::HEAD).await?).map_err(invalid)?;
        let head = Head {
            format_version: inline::VERSION,
            pointer,
            inline: objects
                .into_iter()
                .map(|(p, b)| (p, STANDARD.encode(b)))
                .collect(),
        };
        // Validate both images before retiring format 9. Only this call receives the activation ETag.
        let create = encode(&head)?;
        let activated = replace(
            &self.provider,
            encode(&self.activation)?,
            self.stock_version,
        )
        .await?;
        replace(&self.provider, create, activated).await?;
        Ok(())
    }
}
