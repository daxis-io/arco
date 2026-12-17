//! One activation winner can publish one create. Receipt lookup stays in the catalog authority.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use super::{self as inline, Head, TENANT};
use arco_catalog::catalog_authority::{
    InlineCatalogCreate, InlineCatalogFixture, InlineCatalogPublication,
};
use arco_catalog::{
    ArcoStateAdmin, ArcoStateReader, CatalogError, ControlMvpPaths, ControlMvpStateStore,
    ScanRequest, StateScope,
};
use arco_core::scoped_storage::ScopedPath;
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{ReplayBinding, ScopedStorage};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision: Option<String>,
    },
    Spent {
        #[serde(default)]
        pointer_sha256: Option<String>,
        #[serde(default)]
        request: Option<CreateBinding>,
        #[serde(default)]
        generation: Option<u64>,
        // A reopened permit's decision stays with the spend, so it cannot be fenced again.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        decision: Option<String>,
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
    DurableRetry(CreateBinding, u64, Option<String>),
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

fn pointer_sha256(pointer: &Value) -> arco_catalog::Result<String> {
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
                decision,
            }) if rejected == request
                && *expected == pointer_sha256(&head.pointer)?
                && legal_lineage("ready", *generation, decision.as_deref()) =>
            {
                generation.checked_add(1).map(|next| {
                    PublicationSource::DurableRetry(rejected.clone(), next, decision.clone())
                })
            }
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
        let stock = value.get("format_version").and_then(Value::as_u64) == Some(9);
        let head = if stock {
            Head {
                format_version: inline::VERSION,
                pointer: value,
                inline: BTreeMap::new(),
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
            PublicationSource::DurableRetry(request, generation, decision) => {
                // A lost or rejected spend cannot authorize a create PUT. The spend keeps the
                // pinned pointer and create binding, and advances the generation.
                self.activation.native_create_retry = Some(CreateRetry::Spent {
                    pointer_sha256: Some(pointer_sha256(&self.activation.pointer)?),
                    request: Some(request),
                    generation: Some(generation),
                    decision,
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
                    decision: None,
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

// Loopback-only operator. It is a qualification command, not a production route: it pins the
// selected HEAD bytes and their version, checks a fixture-approved typed request, derives the
// next image itself, and performs one version-conditional PUT.
const OPERATOR_SECRET: &str = "moraine-native-loopback-operator-approval-v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperatorRequest {
    action: String,
    root: String,
    authority: String,
    key: String,
    if_match: String,
    pointer_sha256: String,
    principal: String,
    operation: String,
    request_digest: String,
    receipt_key: Vec<u8>,
    expected_state: String,
    expected_generation: u64,
    decision: String,
}

fn refused(reason: &str) -> Value {
    json!({"status": "refused", "reason": reason})
}

// Exact shapes of the bounded one-reopen protocol. The witness Ready(1) and its spend Spent(2)
// are undecided. The fence Fenced(3) and the reopened Ready(4) and its spend Spent(5) carry one
// nonempty decision. Every other (state, generation, decision) tuple is malformed.
fn legal_lineage(state: &str, generation: u64, decision: Option<&str>) -> bool {
    let decided = decision.is_some_and(|value| !value.is_empty());
    match (state, generation) {
        ("ready", 1) | ("spent", 2) => decision.is_none(),
        ("fenced", 3) | ("ready", 4) | ("spent", 5) => decided,
        _ => false,
    }
}

// Every selected receipt keyed by its authoritative receipt key (scan prefix = receipt tag).
async fn selected_receipts(
    memory: ScopedStorage,
    scope: StateScope,
) -> Result<Vec<(Vec<u8>, Value)>, Box<dyn std::error::Error>> {
    let store = ControlMvpStateStore::new(memory, scope)?;
    let token = store.current_state_token().await?;
    let reader = store.read_at(token).await?;
    let page = reader.scan(ScanRequest::new(vec![3])).await?;
    if page.continuation().is_some() {
        return Err("unexpected paginated cut".into());
    }
    page.entries()
        .iter()
        .map(
            |entry| -> Result<(Vec<u8>, Value), Box<dyn std::error::Error>> {
                Ok((
                    entry.key().to_vec(),
                    serde_json::from_slice::<Value>(entry.value().bytes())?,
                ))
            },
        )
        .collect()
}

// Receipt-first: replay only the receipt stored under this exact key with a matching binding.
fn matching_receipt(
    receipts: &[(Vec<u8>, Value)],
    req: &OperatorRequest,
    workspace: &str,
) -> Value {
    let found = receipts.iter().find(|(key, receipt)| {
        let binding = &receipt["binding"];
        key.as_slice() == req.receipt_key.as_slice()
            && binding["operationFamily"] == req.operation.as_str()
            && binding["principalId"] == req.principal.as_str()
            && binding["requestDigest"] == req.request_digest.as_str()
            && binding["scope"]["tenantId"] == TENANT
            && binding["scope"]["root"]["workspaceId"] == workspace
    });
    found.map_or_else(
        || refused("no selected receipt matches this request"),
        |(_, receipt)| json!({"status": "replayed", "value": receipt["response"]}),
    )
}

fn next_generation(generation: u64) -> Result<u64, Value> {
    generation
        .checked_add(1)
        .ok_or_else(|| refused("retry generation would overflow"))
}

// Decides the next retry record from the pinned selection. Each refusal is a zero-write reply.
fn next_permit(
    store: &ScopedStorage,
    req: &OperatorRequest,
    head: &Head,
) -> Result<CreateRetry, Value> {
    let Some(retry) = head.native_create_retry.as_ref() else {
        return Err(refused("no retry permit is selected"));
    };
    let (state, pointer, request, generation, decision) = match retry {
        CreateRetry::Spent {
            pointer_sha256: Some(pointer),
            request: Some(request),
            generation: Some(generation),
            decision,
        } => ("spent", pointer, request, *generation, decision.clone()),
        CreateRetry::Ready {
            pointer_sha256: pointer,
            request,
            generation,
            decision,
        } => ("ready", pointer, request, *generation, decision.clone()),
        CreateRetry::Fenced {
            pointer_sha256: pointer,
            request,
            generation,
            decision,
        } => (
            "fenced",
            pointer,
            request,
            *generation,
            Some(decision.clone()),
        ),
        CreateRetry::Spent { .. } => return Err(refused("legacy unbound spent record")),
    };
    if !legal_lineage(state, generation, decision.as_deref()) {
        return Err(refused("retry lineage is not a legal protocol shape"));
    }
    if state != req.expected_state {
        return Err(refused("selected state differs from the approved state"));
    }
    if generation != req.expected_generation {
        return Err(refused(
            "version lineage differs from the approved generation",
        ));
    }
    if *pointer != req.pointer_sha256 {
        return Err(refused("retry record pointer does not match"));
    }
    if request.receipt_key != req.receipt_key {
        return Err(refused("create key does not match the original binding"));
    }
    if request.caller.principal_id != req.principal {
        return Err(refused("principal does not match the original binding"));
    }
    if request.caller.operation_family != req.operation {
        return Err(refused("operation does not match the original binding"));
    }
    if request.caller.request_digest != req.request_digest {
        return Err(refused(
            "request digest does not match the original binding",
        ));
    }
    if !request.caller.scope.is(store.scope()) {
        return Err(refused("scope does not match the original binding"));
    }
    let next = match req.action.as_str() {
        "fence" => {
            // One decision consumes the create's permit identity. Any later fence is refused.
            if state != "spent" || decision.is_some() {
                return Err(refused(
                    "a permit decision was already consumed for this create",
                ));
            }
            CreateRetry::Fenced {
                pointer_sha256: req.pointer_sha256.clone(),
                request: request.clone(),
                generation: next_generation(generation)?,
                decision: req.decision.clone(),
            }
        }
        "reopen" => {
            if state != "fenced" || decision.as_deref() != Some(req.decision.as_str()) {
                return Err(refused("decision does not match the fenced record"));
            }
            CreateRetry::Ready {
                pointer_sha256: req.pointer_sha256.clone(),
                request: request.clone(),
                generation: next_generation(generation)?,
                decision: Some(req.decision.clone()),
            }
        }
        _ => return Err(refused("unknown operator action")),
    };
    Ok(next)
}

// The record an operator transition would write. Only the fenced and ready shapes are produced.
fn outgoing_legal(next: &CreateRetry) -> bool {
    match next {
        CreateRetry::Fenced {
            generation,
            decision,
            ..
        } => legal_lineage("fenced", *generation, Some(decision.as_str())),
        CreateRetry::Ready {
            generation,
            decision,
            ..
        } => legal_lineage("ready", *generation, decision.as_deref()),
        CreateRetry::Spent { .. } => false,
    }
}

pub(super) async fn operator(
    store: &ScopedStorage,
    workspace: &str,
    args: &[String],
) -> Result<Value, Box<dyn std::error::Error>> {
    let [raw] = args else {
        return Err("expected one operator request".into());
    };
    let mut value: Value = serde_json::from_str(raw)?;
    let approval = value
        .as_object_mut()
        .and_then(|map| map.remove("approval"))
        .and_then(|approval| approval.as_str().map(str::to_owned))
        .ok_or("missing operator approval")?;
    let fields = value
        .as_object()
        .ok_or("operator request must be an object")?
        .iter()
        .collect::<BTreeMap<_, _>>();
    let mut signed = OPERATOR_SECRET.as_bytes().to_vec();
    signed.push(b'\n');
    signed.extend(serde_json::to_vec(&fields)?);
    if format!("{:x}", Sha256::digest(&signed)) != approval {
        return Ok(refused("approval does not cover this request"));
    }
    let req: OperatorRequest = serde_json::from_value(value)?;
    if req.root != workspace {
        return Ok(refused("workspace root mismatch"));
    }
    if req.authority != "catalog" {
        return Ok(refused("authority mismatch"));
    }
    if req.key != inline::HEAD {
        return Ok(refused("key mismatch"));
    }
    let (selected, meta) = inline::pin_image(store).await?;
    // Exact binding: the provider ETag, verbatim with its quotes, is the CAS identity. The
    // adapter's version token wraps that same ETag and is never compared as a bare string.
    if meta.etag.as_deref() != Some(req.if_match.as_str()) {
        return Ok(refused("pinned token does not match if_match"));
    }
    let head: Head = serde_json::from_value(selected)?;
    if head.format_version != inline::VERSION {
        return Ok(refused("selected HEAD is not format 9001"));
    }
    if pointer_sha256(&head.pointer)? != req.pointer_sha256 {
        return Ok(refused("pinned parent pointer does not match"));
    }
    if !head.inline.is_empty() {
        let scope = StateScope::new(TENANT, workspace, "catalog");
        let Ok(cut) = inline::open_cut(store, workspace, head).await else {
            return Ok(refused("unreadable selected cut"));
        };
        let Ok(receipts) = selected_receipts(cut.memory, scope).await else {
            return Ok(refused("unreadable selected cut"));
        };
        return Ok(matching_receipt(&receipts, &req, workspace));
    }
    let next = match next_permit(store, &req, &head) {
        Ok(next) => next,
        Err(reply) => return Ok(reply),
    };
    // The outgoing record must itself be a legal protocol shape before any conditional PUT.
    // This covers fence and reopen, so an empty decision can never reach the write.
    if !outgoing_legal(&next) {
        return Ok(refused(
            "outgoing retry lineage is not a legal protocol shape",
        ));
    }
    let image = Head {
        format_version: inline::VERSION,
        pointer: head.pointer.clone(),
        inline: BTreeMap::new(),
        native_create_retry: Some(next),
    };
    let bytes = encode(&image)?;
    let result = store
        .put_raw(
            inline::HEAD,
            bytes,
            WritePrecondition::MatchesVersion(meta.version.clone()),
        )
        .await;
    Ok(match result {
        Ok(WriteResult::Success { version }) if !version.is_empty() => {
            json!({"status": "applied", "version": version})
        }
        Ok(WriteResult::PreconditionFailed { .. }) => json!({"status": "stale"}),
        _ => json!({"status": "unknown"}),
    })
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
            inline: BTreeMap::new(),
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

    #[test]
    fn lineage_gate_accepts_exactly_the_protocol_shapes() {
        let decided = Some("operator-decision-1");
        for (state, generation, decision, legal) in [
            ("ready", 1, None, true),
            ("spent", 2, None, true),
            ("fenced", 3, decided, true),
            ("ready", 4, decided, true),
            ("spent", 5, decided, true),
            ("ready", 2, None, false),
            ("spent", 1, None, false),
            ("ready", 5, decided, false),
            ("spent", 4, decided, false),
            ("ready", 1, decided, false),
            ("spent", 2, decided, false),
            ("fenced", 3, None, false),
            ("ready", 4, None, false),
            ("spent", 5, None, false),
            ("fenced", 3, Some(""), false),
            ("ready", 4, Some(""), false),
            ("ready", u64::MAX, decided, false),
            ("pending", 1, None, false),
        ] {
            assert_eq!(
                legal_lineage(state, generation, decision),
                legal,
                "{state} {generation} {decision:?}"
            );
        }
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
