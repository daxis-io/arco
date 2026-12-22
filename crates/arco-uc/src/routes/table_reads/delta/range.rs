//! Single-object reads against an in-process verified Delta snapshot binding.

use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotObject;
use arco_core::storage::ObjectMeta;
#[cfg(feature = "qualification-range-phases")]
use arco_core::storage::qualification_range::{Phase, mark};
use axum::response::Response;
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    MAX_PINNED_DELTA_VERSION, READ_TIMEOUT, SnapshotAuthority, SnapshotRead, SnapshotSource,
    UnityCatalogError, UnityCatalogRequestContext, UnityCatalogResult, UnityCatalogState, audit,
    authorize_snapshot, bad_request, changed_object, identity_unavailable, json_response,
    limit_exceeded, sha256_hex, table_read_conflict, table_read_storage_error, verify_snapshot,
};

mod http;

pub use http::preview_routes;

const MAX_RANGE_BYTES: u64 = 1024 * 1024;

/// Browser request payload for an owner-held Delta binding.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeltaObjectRangeRequest {
    /// Table selected in the verified binding.
    pub table_id: Uuid,
    /// Exact committed Delta version.
    pub delta_version: i64,
    /// Snapshot ID from the verified input identity.
    pub expected_snapshot_id: String,
    /// Exact manifest member path, relative to the governed table root.
    pub path: String,
    /// Inclusive byte offset.
    pub start: u64,
    /// Exclusive byte offset. The maximum span is 1 MiB.
    pub end: u64,
}

/// Owner-side binding for one authenticated principal and exact snapshot.
///
/// Keep this value in trusted server code. The host owns its lifetime and
/// must apply any endpoint-specific admission policy for each request.
pub struct VerifiedDeltaRangeSnapshot {
    tenant: String,
    workspace: String,
    principal: String,
    table_id: String,
    version: i64,
    snapshot_id: String,
    identity: Value,
    source: SnapshotSource,
    objects: Vec<(ManagedDeltaSnapshotObject, ObjectMeta)>,
}

/// Prepares an exact snapshot using the descriptor/bundle reader. Captures provider identity from the same responses as the bytes
/// hashed during verification, then releases the buffered snapshot bytes.
///
/// # Errors
/// Refuses unauthorized, unfinalized or unsupported snapshots and storage
/// that cannot bind verification bytes to provider metadata.
pub async fn prepare_delta_range_snapshot(
    state: &UnityCatalogState,
    ctx: &UnityCatalogRequestContext,
    table_id: Uuid,
    version: i64,
) -> UnityCatalogResult<VerifiedDeltaRangeSnapshot> {
    require_enabled(state)?;
    let principal = ctx
        .user_id
        .as_ref()
        .filter(|id| !id.is_empty())
        .ok_or_else(binding_denied)?;
    if version < 0 {
        return Err(bad_request("delta_read_invalid_table_id_or_version"));
    }
    if version > MAX_PINNED_DELTA_VERSION {
        return Err(limit_exceeded());
    }
    let table_id = table_id.to_string();
    let verified = tokio::time::timeout(
        READ_TIMEOUT,
        verify_snapshot(
            state,
            ctx,
            &table_id,
            version,
            None,
            SnapshotRead::RangeBinding,
        ),
    )
    .await
    .map_err(|_| deadline_exceeded())??;
    let objects = verified
        .snapshot
        .objects
        .into_iter()
        .map(|object| {
            Ok((
                object.identity,
                object.provider_identity.ok_or_else(identity_unavailable)?,
            ))
        })
        .collect::<UnityCatalogResult<_>>()?;
    let snapshot_id = verified
        .identity
        .get("snapshot_id")
        .and_then(Value::as_str)
        .ok_or_else(identity_unavailable)?
        .to_owned();
    Ok(VerifiedDeltaRangeSnapshot {
        tenant: ctx.tenant.clone(),
        workspace: ctx.workspace.clone(),
        principal: principal.clone(),
        table_id,
        version,
        snapshot_id,
        identity: verified.identity,
        source: verified.authority.source,
        objects,
    })
}

impl VerifiedDeltaRangeSnapshot {
    /// The existing table-read input identity for this binding.
    #[must_use]
    pub const fn input_identity(&self) -> &Value {
        &self.identity
    }

    /// The verified manifest, in the same order as the existing bundle.
    pub fn objects(&self) -> impl Iterator<Item = &ManagedDeltaSnapshotObject> {
        self.objects.iter().map(|(object, _)| object)
    }

    /// Returns one bounded range as JSON with input, object and range evidence.
    ///
    /// Checks current SELECT and the governed source before the conditional
    /// read. A change in authority can race with I/O in flight. The bytes
    /// stay buffered until the table, governed source, SELECT and disclosure
    /// fence have been checked again. Revocation after return cannot retract
    /// those bytes. The host must apply its own admission policy before release.
    ///
    /// # Errors
    /// Returns 403 for mismatched scope or principal or denied authority, 409
    /// for a different pin or changed object, 404 for non-members, and 400
    /// for empty, reversed, oversized or out-of-object ranges. Unavailable
    /// authority or unsupported storage returns 503.
    pub async fn read_range(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        request: &DeltaObjectRangeRequest,
    ) -> UnityCatalogResult<Response> {
        #[cfg(feature = "qualification-range-phases")]
        mark(Phase::RangeBegin);
        require_enabled(state)?;
        self.require_match(
            ctx,
            &request.table_id.to_string(),
            request.delta_version,
            &request.expected_snapshot_id,
        )?;
        tokio::time::timeout(READ_TIMEOUT, async {
            let authority = self.authorize_source(state, ctx).await?;
            let (object, expected) = self
                .objects
                .iter()
                .find(|(object, _)| object.path == request.path)
                .ok_or_else(object_not_in_snapshot)?;
            let (start, end) = (request.start, request.end);
            let length = end.saturating_sub(start);
            if length == 0 || length > MAX_RANGE_BYTES || end > object.byte_size {
                return Err(bad_request("delta_read_invalid_range"));
            }
            authority.governance(ctx)?.check(&object.path)?;
            authority.authorization.revalidate(state, ctx).await?;
            let path = format!(
                "{}/{}",
                authority.source.root.paths.table_root(),
                object.path
            );
            let bytes = authority
                .source
                .storage()
                .get_range_if_match(&path, start..end, expected)
                .await
                .map_err(|error| match error {
                    arco_core::Error::PreconditionFailed { .. } | arco_core::Error::NotFound(_) => {
                        changed_object()
                    }
                    error => table_read_storage_error(&error),
                })?;
            if u64::try_from(bytes.len()).ok() != Some(length) {
                return Err(changed_object());
            }

            #[cfg(feature = "qualification-range-phases")]
            mark(Phase::EncodeBegin);
            let response = json_response(&json!({
                "input_identity": self.identity,
                "object": object,
                "object_version_sha256": sha256_hex(expected.version.as_bytes()),
                "range": {"start": start, "end": end},
                "data_base64": base64::engine::general_purpose::STANDARD.encode(&bytes),
            }))?;
            #[cfg(feature = "qualification-range-phases")]
            mark(Phase::EncodeEnd);
            let final_authority = self.authorize_source(state, ctx).await?;
            self.authorize_disclosure(state, ctx, final_authority, [&object.path])
                .await?;
            #[cfg(feature = "qualification-range-phases")]
            mark(Phase::FinalAuthorizationEnd);
            Ok(response)
        })
        .await
        .map_err(|_| deadline_exceeded())?
    }

    fn require_match(
        &self,
        ctx: &UnityCatalogRequestContext,
        table_id: &str,
        delta_version: i64,
        expected_snapshot_id: &str,
    ) -> UnityCatalogResult<()> {
        if self.tenant != ctx.tenant
            || self.workspace != ctx.workspace
            || ctx.user_id.as_deref() != Some(&self.principal)
        {
            return Err(binding_denied());
        }
        if table_id != self.table_id
            || delta_version != self.version
            || expected_snapshot_id != self.snapshot_id
        {
            return Err(UnityCatalogError::Conflict {
                message: "table_read_snapshot_mismatch".into(),
            });
        }
        Ok(())
    }

    async fn authorize_disclosure<'a>(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
        authority: SnapshotAuthority,
        paths: impl IntoIterator<Item = &'a String>,
    ) -> UnityCatalogResult<()> {
        let governance = authority.governance(ctx)?;
        for path in paths {
            governance.check(path)?;
        }
        authority.authorization.revalidate(state, ctx).await?;
        audit::emit_table_read_allow(
            state,
            ctx,
            &self.table_id,
            &self.snapshot_id,
            &authority.authorization.observed.published.ledger_watermark,
            &authority.authorization.decision,
        );
        Ok(())
    }

    async fn authorize_source(
        &self,
        state: &UnityCatalogState,
        ctx: &UnityCatalogRequestContext,
    ) -> UnityCatalogResult<SnapshotAuthority> {
        let authority =
            authorize_snapshot(state, ctx, &self.table_id, SnapshotRead::RangeBinding).await?;
        if !self.source.matches(&authority.source) {
            return Err(table_read_conflict());
        }
        Ok(authority)
    }
}

fn object_not_in_snapshot() -> UnityCatalogError {
    UnityCatalogError::NotFound {
        message: "delta_read_object_not_in_snapshot".into(),
    }
}

fn binding_denied() -> UnityCatalogError {
    UnityCatalogError::Forbidden {
        message: "delta_read_binding_scope_denied".into(),
    }
}

fn require_enabled(state: &UnityCatalogState) -> UnityCatalogResult<()> {
    if state.config.table_reads_enabled {
        Ok(())
    } else {
        Err(UnityCatalogError::ServiceUnavailable {
            message: "delta_read_unavailable".into(),
        })
    }
}

fn deadline_exceeded() -> UnityCatalogError {
    UnityCatalogError::ServiceUnavailable {
        message: "delta_read_deadline_exceeded".into(),
    }
}
