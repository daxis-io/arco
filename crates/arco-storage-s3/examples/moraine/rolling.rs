//! One activation winner can publish one create. Receipt lookup stays in the catalog authority.

use std::sync::{Arc, Mutex};

use super::{self as inline, Head, TENANT};
use arco_catalog::catalog_authority::{
    InlineCatalogCreate, InlineCatalogFixture, InlineCatalogPublication,
};
use arco_catalog::{CatalogError, ControlMvpPaths};
use arco_core::scoped_storage::ScopedPath;
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{ReplayBinding, ScopedStorage};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Default)]
pub struct Rolling {
    native_retry: Option<Arc<NativeRetry>>,
}

struct NativeRetry {
    workspace: String,
    durable: bool,
    rejected: Mutex<Option<RejectedCreate>>,
}

struct RejectedCreate {
    version: String,
    request: CreateBinding,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateBinding {
    receipt_key: Vec<u8>,
    caller: ReplayBinding,
}

// Every durable state carries its pinned pointer and create binding. Each transition advances
// `generation`, so earlier HEAD bytes never reappear. A bare legacy spent record has no
// binding, parses as closed, and never matches a permit.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum CreateRetry {
    Ready {
        pointer_sha256: String,
        request: CreateBinding,
        generation: u64,
    },
    Spent {
        #[serde(default)]
        pointer_sha256: Option<String>,
        #[serde(default)]
        request: Option<CreateBinding>,
        #[serde(default)]
        generation: Option<u64>,
    },
    Fenced {
        pointer_sha256: String,
        request: CreateBinding,
        generation: u64,
        decision: String,
    },
}

enum PublicationSource {
    Stock(Option<(Arc<NativeRetry>, CreateBinding)>),
    RejectedCreate,
    // The permit's create binding and the generation its spend will carry.
    DurableRetry(CreateBinding, u64),
}

struct Publication {
    provider: ScopedStorage,
    memory: ScopedStorage,
    selected_version: String,
    activation: Head,
    source: PublicationSource,
    durable: bool,
    before: Vec<ScopedPath>,
}

impl Rolling {
    pub fn native_retry(workspace: String, durable: bool) -> Self {
        Self {
            native_retry: Some(Arc::new(NativeRetry {
                workspace,
                durable,
                rejected: Mutex::new(None),
            })),
        }
    }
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

fn acknowledged(result: arco_core::Result<WriteResult>) -> arco_catalog::Result<String> {
    match result {
        Ok(WriteResult::Success { version }) if !version.is_empty() => Ok(version),
        Ok(WriteResult::PreconditionFailed { .. }) => Err(CatalogError::CasFailed {
            message: "conditional inline HEAD lost".into(),
        }),
        result => Err(CatalogError::AmbiguousAuthorityOutcome {
            message: format!("conditional inline HEAD unacknowledged: {result:?}"),
        }),
    }
}

fn pointer_sha256(pointer: &serde_json::Value) -> arco_catalog::Result<String> {
    let bytes = arco_core::canonical_json::to_canonical_bytes(pointer).map_err(invalid)?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

async fn advance_retry_head(
    provider: &ScopedStorage,
    head: &Head,
    previous: &str,
) -> arco_catalog::Result<String> {
    let image = encode(head).map_err(|error| CatalogError::AmbiguousAuthorityOutcome {
        message: format!("native create retry state cannot be recorded: {error}"),
    })?;
    let result = provider
        .put_raw(
            inline::HEAD,
            image,
            WritePrecondition::MatchesVersion(previous.to_owned()),
        )
        .await;
    match result {
        Ok(WriteResult::Success { version }) if !version.is_empty() && version != previous => {
            Ok(version)
        }
        result => Err(CatalogError::AmbiguousAuthorityOutcome {
            message: format!("native create retry state transition unconfirmed: {result:?}"),
        }),
    }
}

// Decides whether this request may publish: a durable permit must match the pinned pointer and
// create binding, and a witness-only fixture must match its one-use rejected create.
fn retry_permit(
    state: &NativeRetry,
    head: &Head,
    request: &CreateBinding,
    version: &str,
) -> arco_catalog::Result<Option<PublicationSource>> {
    if state.durable {
        return Ok(match &head.native_create_retry {
            Some(CreateRetry::Ready {
                pointer_sha256: expected,
                request: rejected,
                generation,
            }) if rejected == request && *expected == pointer_sha256(&head.pointer)? => Some(
                PublicationSource::DurableRetry(rejected.clone(), *generation + 1),
            ),
            _ => None,
        });
    }
    if head.native_create_retry.is_some() {
        return Ok(None);
    }
    let consumed = state
        .rejected
        .lock()
        .map_err(invalid)?
        .take_if(|rejected| rejected.version == version && rejected.request == *request)
        .is_some();
    Ok(consumed.then_some(PublicationSource::RejectedCreate))
}

#[async_trait::async_trait]
impl InlineCatalogFixture for Rolling {
    async fn open(
        &self,
        storage: &ScopedStorage,
        create: Option<InlineCatalogCreate<'_>>,
    ) -> arco_catalog::Result<(ScopedStorage, Option<Box<dyn InlineCatalogPublication>>)> {
        let workspace = storage.workspace_id();
        let native = self.native_retry.as_deref();
        if storage.tenant_id() != TENANT
            || !workspace.starts_with("inline-proof-rolling-")
            || native.is_some_and(|retry| workspace != retry.workspace)
        {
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
                native_create_retry: None,
            }
        } else {
            serde_json::from_value(value).map_err(invalid)?
        };
        if native.is_some() && head.format_version != inline::VERSION {
            return Err(invalid("native retry requires format 9001"));
        }
        let memory = inline::open_cut(storage, workspace, head.clone())
            .await
            .map_err(invalid)?
            .memory;
        let retry = self
            .native_retry
            .as_ref()
            .zip(create.as_ref())
            .and_then(|(state, request)| {
                let caller = request.binding?;
                caller.scope.is(storage.scope()).then(|| {
                    (
                        Arc::clone(state),
                        CreateBinding {
                            receipt_key: request.receipt_key.to_vec(),
                            caller: caller.clone(),
                        },
                    )
                })
            });
        let source = if stock && create.is_some() {
            if inline::sequence(&head.pointer).map_err(invalid)? >= 3 {
                return Err(invalid("create would exceed the three-revision fixture"));
            }
            Some(PublicationSource::Stock(retry))
        } else if let Some((state, request)) = retry
            && head.inline.is_empty()
        {
            retry_permit(&state, &head, &request, &meta.version)?
        } else {
            None
        };
        let publisher: Option<Box<dyn InlineCatalogPublication>> = if let Some(source) = source {
            let before = memory
                .list(&ControlMvpPaths::new("catalog").base_prefix())
                .await?;
            Some(Box::new(Publication {
                provider: storage.clone(),
                memory: memory.clone(),
                selected_version: meta.version,
                activation: head,
                source,
                durable: native.is_some_and(|state| state.durable),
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
    async fn publish(mut self: Box<Self>) -> arco_catalog::Result<()> {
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
            native_create_retry: None,
        };
        // Validate both images before retiring format 9.
        let create = encode(&head)?;
        let (activated, retry) = match self.source {
            PublicationSource::Stock(retry) if self.durable => {
                let version =
                    advance_retry_head(&self.provider, &self.activation, &self.selected_version)
                        .await?;
                (version, retry)
            }
            PublicationSource::Stock(retry) => {
                let result = self
                    .provider
                    .put_raw(
                        inline::HEAD,
                        encode(&self.activation)?,
                        WritePrecondition::MatchesVersion(self.selected_version),
                    )
                    .await;
                (acknowledged(result)?, retry)
            }
            PublicationSource::RejectedCreate => (self.selected_version, None),
            PublicationSource::DurableRetry(request, generation) => {
                // A lost or rejected spend cannot authorize a create PUT. The spend keeps the
                // pinned pointer and create binding, and advances the generation.
                self.activation.native_create_retry = Some(CreateRetry::Spent {
                    pointer_sha256: Some(pointer_sha256(&self.activation.pointer)?),
                    request: Some(request),
                    generation: Some(generation),
                });
                let version =
                    advance_retry_head(&self.provider, &self.activation, &self.selected_version)
                        .await?;
                (version, None)
            }
        };
        let result = self
            .provider
            .put_raw(
                inline::HEAD,
                create,
                WritePrecondition::MatchesVersion(activated.clone()),
            )
            .await;
        // Only a typed conditional rejection plus an exact pin can grant the one retry.
        if let Some((state, request)) = retry
            && let Ok(WriteResult::PreconditionFailed { current_version }) = &result
            && current_version == &activated
            && inline::pin_image(&self.provider)
                .await
                .is_ok_and(|(selected, meta)| {
                    meta.version == activated
                        && serde_json::from_value::<Head>(selected)
                            .is_ok_and(|head| head == self.activation)
                })
        {
            if state.durable {
                let pointer_sha256 = pointer_sha256(&self.activation.pointer).map_err(|error| {
                    CatalogError::AmbiguousAuthorityOutcome {
                        message: format!(
                            "native create retry cannot bind the activation pointer: {error}"
                        ),
                    }
                })?;
                self.activation.native_create_retry = Some(CreateRetry::Ready {
                    pointer_sha256,
                    request,
                    generation: 1,
                });
                advance_retry_head(&self.provider, &self.activation, &activated).await?;
            } else {
                *state.rejected.lock().map_err(invalid)? = Some(RejectedCreate {
                    version: activated,
                    request,
                });
            }
        } else if self.durable && matches!(&result, Ok(WriteResult::PreconditionFailed { .. })) {
            return Err(CatalogError::AmbiguousAuthorityOutcome {
                message: "native create was rejected without a usable retry witness or receipt"
                    .into(),
            });
        }
        acknowledged(result)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::{ControlCatalogAuthority, StateScope, WriteOptions};
    use arco_storage_object_store::ObjectStoreBackend;
    use object_store::memory::InMemory;

    async fn activate(workspace: &str) -> inline::Result<(ScopedStorage, String)> {
        let memory = Arc::new(InMemory::new());
        let backend = ObjectStoreBackend::new_with_ordered_listing_and_conditional_write_store(
            memory.clone(),
            memory,
            None,
        );
        let storage = ScopedStorage::new(Arc::new(backend), TENANT, workspace)?;
        let authority = ControlCatalogAuthority::new(
            storage.clone(),
            StateScope::new(TENANT, workspace, "catalog"),
        )?
        .with_projection_notifier(Arc::new(inline::NoDelivery));
        authority
            .create_catalog("seed", None, WriteOptions::default())
            .await?;
        let (pointer, meta) = inline::pin_image(&storage).await?;
        let head = Head {
            format_version: inline::VERSION,
            pointer,
            inline: std::collections::BTreeMap::new(),
            native_create_retry: None,
        };
        let version = acknowledged(
            storage
                .put_raw(
                    inline::HEAD,
                    encode(&head)?,
                    WritePrecondition::MatchesVersion(meta.version),
                )
                .await,
        )?;
        Ok((storage, version))
    }

    #[tokio::test]
    async fn another_workspace_cannot_use_or_spend_a_shared_publisher_permit() -> inline::Result<()>
    {
        let workspace = "inline-proof-rolling-native-owner";
        let (owner, version) = activate(workspace).await?;
        let (foreign, foreign_version) = activate("inline-proof-rolling-native-foreign").await?;
        // Independent stores can return identical opaque version tokens in different roots.
        assert_eq!(version, foreign_version);
        let binding = |storage: &ScopedStorage| {
            ReplayBinding::new(storage.scope(), "caller", "create_catalog", "a".repeat(64))
        };
        let owner_binding = binding(&owner)?;
        let foreign_binding = binding(&foreign)?;
        let receipt_key = b"same-receipt-key";
        let publisher = Rolling::native_retry(workspace.to_owned(), false);
        let state = publisher
            .native_retry
            .as_ref()
            .ok_or("missing fixture state")?;
        *state.rejected.lock().map_err(invalid)? = Some(RejectedCreate {
            version: version.clone(),
            request: CreateBinding {
                receipt_key: receipt_key.to_vec(),
                caller: owner_binding.clone(),
            },
        });

        let refused = publisher
            .open(
                &foreign,
                Some(InlineCatalogCreate {
                    receipt_key,
                    binding: Some(&foreign_binding),
                }),
            )
            .await;
        assert!(matches!(
            refused,
            Err(CatalogError::InvariantViolation { message })
                if message == "dedicated rolling fixture required"
        ));
        let open_owner = || {
            publisher.open(
                &owner,
                Some(InlineCatalogCreate {
                    receipt_key,
                    binding: Some(&owner_binding),
                }),
            )
        };
        assert!(open_owner().await?.1.is_some());
        assert!(open_owner().await?.1.is_none());
        assert_eq!(inline::pin_image(&owner).await?.1.version, version);
        assert_eq!(
            inline::pin_image(&foreign).await?.1.version,
            foreign_version
        );
        Ok(())
    }

    #[tokio::test]
    async fn replay_binding_scope_preserves_the_owner_permit() -> inline::Result<()> {
        let (owner, version) = activate("inline-proof-rolling-native-owner").await?;
        let (foreign, foreign_version) = activate("inline-proof-rolling-native-foreign").await?;
        assert_eq!(version, foreign_version);
        let binding = |storage: &ScopedStorage| {
            ReplayBinding::new(storage.scope(), "caller", "create_catalog", "a".repeat(64))
        };
        let owner_binding = binding(&owner)?;
        let foreign_binding = binding(&foreign)?;
        let receipt_key = b"same-receipt-key";
        let mut publisher = Rolling::native_retry(foreign.workspace_id().to_owned(), false);
        let state = publisher
            .native_retry
            .as_ref()
            .ok_or("missing fixture state")?;
        *state.rejected.lock().map_err(invalid)? = Some(RejectedCreate {
            version: version.clone(),
            request: CreateBinding {
                receipt_key: receipt_key.to_vec(),
                caller: owner_binding.clone(),
            },
        });

        let (_, foreign_candidate) = publisher
            .open(
                &foreign,
                Some(InlineCatalogCreate {
                    receipt_key,
                    binding: Some(&foreign_binding),
                }),
            )
            .await?;
        assert!(
            foreign_candidate.is_none(),
            "foreign replay binding borrowed the owner permit"
        );

        // Reconfigure this fixture in place so the owner can claim the same slot.
        let state = publisher
            .native_retry
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or("fixture state is shared")?;
        state.workspace = owner.workspace_id().to_owned();
        let (_, owner_candidate) = publisher
            .open(
                &owner,
                Some(InlineCatalogCreate {
                    receipt_key,
                    binding: Some(&owner_binding),
                }),
            )
            .await?;
        assert!(
            owner_candidate.is_some(),
            "foreign request spent the owner permit"
        );
        assert_eq!(inline::pin_image(&owner).await?.1.version, version);
        assert_eq!(
            inline::pin_image(&foreign).await?.1.version,
            foreign_version
        );
        Ok(())
    }
}
