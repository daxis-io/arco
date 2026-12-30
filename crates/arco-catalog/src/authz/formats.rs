//! The format-capability marker and the production activation check
//! (ADR-045 section 14.3).
//!
//! A scope moves to the ADR-045 formats in one forward step: the offline
//! `authz-cutover` command publishes the scope's **format-capability marker**
//! with `DoesNotExist`. Until the marker exists, nothing new is written:
//!
//! - catalog records stay version 1 and unowned;
//! - receipts, idempotency claims and transaction records stay unbound;
//! - Parquet snapshots keep their old columns.
//!
//! The marker binds the **exact scope**, meaning the tenant and the authority
//! root, and the minimum reader and writer capabilities. A binary writes the
//! new formats only where the marker's scope equals the request's scope and
//! its own capabilities meet the marker's minimums ([`activation_check`]).
//! Every other outcome fails closed: a marker for another scope, an unreadable
//! marker, or a binary below the minimums.
//!
//! The marker is forward-only. Unless release 0 qualifies as a rollback floor
//! (ADR-045 D12), a scope with a marker must not be served by a binary that
//! predates this module.

use serde::{Deserialize, Serialize};

use arco_core::{AuthorityScope, BoundScope, ReplayBinding, ScopedStorage};

use crate::error::{CatalogError, Result};

/// Scope-relative object path of the format-capability marker.
///
/// It sits under `manifests/`, which every component that runs the activation
/// check already reads (the storage access contract's
/// `format-capability-marker` family), so the check adds no new read
/// permission on deployments that grant reads by prefix. Only the offline
/// cutover tooling writes it.
pub const FORMAT_MARKER_PATH: &str = "manifests/format-capability-marker.json";

/// The persisted version of [`FormatCapabilityMarkerV1`].
pub const FORMAT_MARKER_VERSION: u32 = 1;

/// Upper bound on a marker object, so a corrupt or hostile object is never
/// read unbounded.
const MAX_MARKER_BYTES: usize = 16 * 1024;

/// The ADR-045 release 1 format level.
///
/// It covers V2 catalog records with owners, V3 bound receipts, the Parquet
/// owner column, binding fields in every replay store, the
/// placement-independent Delta replay index and ledger-slot intents.
pub const ADR045_FORMAT_LEVEL_1: u32 = 1;

/// The format levels a binary can read and write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FormatCapabilities {
    /// Highest format level the binary decodes.
    pub reader: u32,
    /// Highest format level the binary writes.
    pub writer: u32,
}

impl FormatCapabilities {
    /// Creates capabilities.
    #[must_use]
    pub const fn new(reader: u32, writer: u32) -> Self {
        Self { reader, writer }
    }
}

/// This binary's capabilities: it reads and writes level 1.
///
/// A binary that only reads level 1 (the reader commit) refuses writes in a
/// scope whose marker requires level 1 writers.
pub const BINARY_FORMAT_CAPABILITIES: FormatCapabilities =
    FormatCapabilities::new(ADR045_FORMAT_LEVEL_1, ADR045_FORMAT_LEVEL_1);

/// The capabilities of a binary that reads level 1 and writes nothing new.
pub const READER_ONLY_FORMAT_CAPABILITIES: FormatCapabilities =
    FormatCapabilities::new(ADR045_FORMAT_LEVEL_1, 0);

/// Minimums whose writer level is one above this binary's: a scope with such
/// a marker serves this binary's reads and refuses its writes.
#[must_use]
pub const fn minimums_above_this_writer() -> FormatCapabilities {
    FormatCapabilities::new(
        BINARY_FORMAT_CAPABILITIES.reader,
        BINARY_FORMAT_CAPABILITIES.writer + 1,
    )
}

/// The minimums a release 1 marker publishes: level 1 readers and writers.
pub const RELEASE_1_MARKER_MINIMUMS: FormatCapabilities =
    FormatCapabilities::new(ADR045_FORMAT_LEVEL_1, ADR045_FORMAT_LEVEL_1);

/// How the marker was published.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MarkerMode {
    /// Ordinary cutover, after eligibility (ADR-045 section 14.3 stage 3).
    Normal,
    /// The narrow recovery-mode exception for an orphaned ledger slot
    /// (ADR-045 section 5.5).
    Recovery {
        /// The recorded recovery reason.
        reason: String,
        /// Slot that required the forward-only transition.
        sequence: u64,
        /// Event ID named by the immutable reservation.
        event_id: String,
    },
}

/// The operator attestation a marker records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MarkerAttestation {
    /// The operator or automation identity that attested.
    pub attested_by: String,
    /// The attested drain of old writers, as recorded by the cutover command.
    pub drain_attestation: String,
    /// When the attestation was made (milliseconds since the epoch).
    pub attested_at_ms: i64,
}

/// The persisted format-capability marker (version 1).
///
/// Path: [`FORMAT_MARKER_PATH`], relative to the scope's storage root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FormatCapabilityMarkerV1 {
    /// Always [`FORMAT_MARKER_VERSION`].
    pub version: u32,
    /// Server-issued marker ID.
    pub marker_id: String,
    /// The exact scope the marker activates.
    pub scope: BoundScope,
    /// The minimum capabilities of every binary that serves the scope.
    pub minimum: FormatCapabilities,
    /// Normal or recovery-mode publication.
    pub mode: MarkerMode,
    /// The recorded attestation.
    pub attestation: MarkerAttestation,
    /// When the marker was published (milliseconds since the epoch).
    pub published_at_ms: i64,
}

impl FormatCapabilityMarkerV1 {
    /// Creates a normal-mode marker for `scope` with the release 1 minimums.
    ///
    /// # Errors
    ///
    /// Returns a validation error for the tenant identity root.
    pub fn new(scope: &AuthorityScope, attestation: MarkerAttestation) -> Result<Self> {
        Ok(Self {
            version: FORMAT_MARKER_VERSION,
            marker_id: ulid::Ulid::new().to_string(),
            scope: BoundScope::from_authority_scope(scope)?,
            minimum: RELEASE_1_MARKER_MINIMUMS,
            mode: MarkerMode::Normal,
            attestation,
            published_at_ms: chrono::Utc::now().timestamp_millis(),
        })
    }

    /// Decodes and validates a marker.
    ///
    /// # Errors
    ///
    /// Returns [`FormatGateError::InvalidMarker`] when the bytes are not a
    /// valid version 1 marker.
    pub fn decode(bytes: &[u8]) -> std::result::Result<Self, FormatGateError> {
        let marker: Self = serde_json::from_slice(bytes)
            .map_err(|error| FormatGateError::InvalidMarker(error.to_string()))?;
        if marker.version != FORMAT_MARKER_VERSION {
            return Err(FormatGateError::InvalidMarker(format!(
                "unsupported format marker version {}",
                marker.version
            )));
        }
        if marker.marker_id.is_empty()
            || marker.attestation.attested_by.is_empty()
            || marker.attestation.drain_attestation.is_empty()
            || marker.minimum.reader == 0
        {
            return Err(FormatGateError::InvalidMarker(
                "format marker is missing its identity, attestation or reader minimum".into(),
            ));
        }
        if let MarkerMode::Recovery {
            reason,
            sequence,
            event_id,
        } = &marker.mode
            && (reason.is_empty() || *sequence == 0 || event_id.is_empty())
        {
            return Err(FormatGateError::InvalidMarker(
                "a recovery-mode format marker must record its reason".into(),
            ));
        }
        marker
            .scope
            .authority_scope()
            .map_err(|error| FormatGateError::InvalidMarker(error.to_string()))?;
        Ok(marker)
    }

    #[cfg(any(test, feature = "format-marker-admin"))]
    fn encode(&self) -> Result<bytes::Bytes> {
        serde_json::to_vec(self)
            .map(bytes::Bytes::from)
            .map_err(|error| CatalogError::Serialization {
                message: format!("failed to encode format marker: {error}"),
            })
    }
}

/// What a request needs from the scope's formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormatAccess {
    /// The request only reads.
    Read,
    /// The request writes. A writer must also read.
    Write,
}

/// The result of the production activation check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormatGate {
    /// The scope has no marker. Only the old formats may be written.
    PreMarker,
    /// The marker binds this exact scope and this binary meets its minimums.
    /// New formats may be written.
    Active(Box<FormatCapabilityMarkerV1>),
}

impl FormatGate {
    /// Whether new formats may be written.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self, Self::Active(_))
    }
}

/// Why the activation check failed closed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatGateError {
    /// The marker object exists but does not decode as a valid marker.
    #[error("format_marker_invalid: {0}")]
    InvalidMarker(String),
    /// The marker in this scope's storage binds another scope.
    #[error("format_marker_scope_mismatch")]
    ScopeMismatch,
    /// This binary reads a lower format level than the marker requires.
    #[error("format_reader_capability_insufficient: requires {required}, supports {supported}")]
    ReaderCapability {
        /// The marker's minimum reader level.
        required: u32,
        /// This binary's reader level.
        supported: u32,
    },
    /// This binary writes a lower format level than the marker requires.
    #[error("format_writer_capability_insufficient: requires {required}, supports {supported}")]
    WriterCapability {
        /// The marker's minimum writer level.
        required: u32,
        /// This binary's writer level.
        supported: u32,
    },
}

impl FormatGateError {
    /// The stable internal code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidMarker(_) => "format_marker_invalid",
            Self::ScopeMismatch => "format_marker_scope_mismatch",
            Self::ReaderCapability { .. } => "format_reader_capability_insufficient",
            Self::WriterCapability { .. } => "format_writer_capability_insufficient",
        }
    }
}

impl From<FormatGateError> for CatalogError {
    fn from(error: FormatGateError) -> Self {
        Self::UnsupportedAuthorityFormat {
            message: error.to_string(),
        }
    }
}

/// The production activation check (ADR-045 section 14.3).
///
/// - No marker: [`FormatGate::PreMarker`].
/// - A marker whose scope is not exactly `request_scope`: fail closed.
/// - A binary below the marker's minimum reader level: fail closed. For a
///   write, a binary below the minimum writer level also fails closed: a
///   scope with a marker never receives old-format writes from a binary that
///   cannot write the new ones.
/// - Otherwise: [`FormatGate::Active`].
///
/// # Errors
///
/// Returns the reason the check failed closed.
pub fn activation_check(
    marker: Option<FormatCapabilityMarkerV1>,
    request_scope: &AuthorityScope,
    binary: FormatCapabilities,
    access: FormatAccess,
) -> std::result::Result<FormatGate, FormatGateError> {
    let Some(marker) = marker else {
        return Ok(FormatGate::PreMarker);
    };
    if !marker.scope.is(request_scope) {
        return Err(FormatGateError::ScopeMismatch);
    }
    if binary.reader < marker.minimum.reader {
        return Err(FormatGateError::ReaderCapability {
            required: marker.minimum.reader,
            supported: binary.reader,
        });
    }
    if access == FormatAccess::Write && binary.writer < marker.minimum.writer {
        return Err(FormatGateError::WriterCapability {
            required: marker.minimum.writer,
            supported: binary.writer,
        });
    }
    Ok(FormatGate::Active(Box::new(marker)))
}

/// Reads the scope's marker, if any.
///
/// A marker that cannot be read is never treated as "no marker": a backend
/// error on the marker key fails closed with
/// [`CatalogError::FormatMarkerUnreadable`], which names the key.
///
/// # Errors
///
/// Returns [`CatalogError::FormatMarkerUnreadable`] when the backend refuses
/// or fails the read, and an unsupported-format error for an invalid or
/// oversized marker.
pub async fn load_format_marker(
    storage: &ScopedStorage,
) -> Result<Option<FormatCapabilityMarkerV1>> {
    let unreadable = |error: &arco_core::Error| {
        tracing::warn!(path = FORMAT_MARKER_PATH, %error, "format-capability marker is unreadable");
        CatalogError::FormatMarkerUnreadable {
            path: FORMAT_MARKER_PATH.to_string(),
        }
    };
    let Some(meta) = storage
        .head_raw(FORMAT_MARKER_PATH)
        .await
        .map_err(|error| unreadable(&error))?
    else {
        return Ok(None);
    };
    if meta.size == 0 || meta.size > MAX_MARKER_BYTES as u64 {
        return Err(FormatGateError::InvalidMarker(format!(
            "format marker size {} is outside 1..={MAX_MARKER_BYTES}",
            meta.size
        ))
        .into());
    }
    let bytes = match storage.get_raw(FORMAT_MARKER_PATH).await {
        Ok(bytes) => bytes,
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. }) => {
            return Err(FormatGateError::InvalidMarker(
                "format marker disappeared after it was observed".into(),
            )
            .into());
        }
        Err(error) => return Err(unreadable(&error)),
    };
    Ok(Some(FormatCapabilityMarkerV1::decode(&bytes)?))
}

/// Loads the scope's marker and runs [`activation_check`] for the storage's
/// own scope with this binary's capabilities.
///
/// # Errors
///
/// Returns a storage error, or an unsupported-format error when the check
/// fails closed.
pub async fn load_format_gate(storage: &ScopedStorage, access: FormatAccess) -> Result<FormatGate> {
    let marker = load_format_marker(storage).await?;
    Ok(activation_check(
        marker,
        storage.scope(),
        BINARY_FORMAT_CAPABILITIES,
        access,
    )?)
}

/// Checks a mandatory marker in one coherent bounded read. Indexed serving
/// already requires this backend capability for HEAD. Absence cannot switch
/// the caller into the pre-marker compatibility mode.
///
/// # Errors
/// Fails closed on a missing, oversized, inconsistent or unsupported marker.
pub async fn load_required_format_gate(
    storage: &ScopedStorage,
    access: FormatAccess,
) -> Result<FormatGate> {
    read_marker_gate(storage, access, true).await
}

/// Check the format marker on a legacy surface that must also verify the
/// bootstrap receipt.
///
/// A versioned bounded GET saves the extra metadata probe
/// on marked scopes. Older adapters retain the normal HEAD and GET check.
///
/// # Errors
/// Refuses invalid or unreadable markers. Only explicit absence selects
/// compatibility mode. Indexed callers must use [`load_required_format_gate`].
pub async fn load_legacy_format_gate(
    storage: &ScopedStorage,
    access: FormatAccess,
) -> Result<FormatGate> {
    read_marker_gate(storage, access, false).await
}

async fn read_marker_gate(
    storage: &ScopedStorage,
    access: FormatAccess,
    required: bool,
) -> Result<FormatGate> {
    let (bytes, meta) = match storage
        .get_bounded_with_meta(FORMAT_MARKER_PATH, MAX_MARKER_BYTES)
        .await
    {
        Ok(found) => found,
        Err(arco_core::Error::UnsupportedOperation { .. }) if !required => {
            return load_format_gate(storage, access).await;
        }
        Err(arco_core::Error::NotFound(_) | arco_core::Error::ResourceNotFound { .. })
            if !required =>
        {
            return Ok(activation_check(
                None,
                storage.scope(),
                BINARY_FORMAT_CAPABILITIES,
                access,
            )?);
        }
        Err(error) => {
            tracing::warn!(path = FORMAT_MARKER_PATH, %error, "format-capability marker is unreadable");
            return Err(CatalogError::FormatMarkerUnreadable {
                path: FORMAT_MARKER_PATH.into(),
            });
        }
    };
    if !(1..=MAX_MARKER_BYTES).contains(&bytes.len()) || bytes.len() as u64 != meta.size {
        return Err(FormatGateError::InvalidMarker("invalid marker length".into()).into());
    }
    Ok(activation_check(
        Some(FormatCapabilityMarkerV1::decode(&bytes)?),
        storage.scope(),
        BINARY_FORMAT_CAPABILITIES,
        access,
    )?)
}

/// Shares the production writer's scope-owned immutable active-marker cache.
pub(crate) async fn cached_write_format_gate(
    storage: &ScopedStorage,
    active: &std::sync::OnceLock<Box<FormatCapabilityMarkerV1>>,
) -> Result<FormatGate> {
    if let Some(marker) = active.get() {
        return Ok(FormatGate::Active(marker.clone()));
    }
    let gate = load_format_gate(storage, FormatAccess::Write).await?;
    if let FormatGate::Active(marker) = &gate {
        let _ = active.set(marker.clone());
    }
    Ok(gate)
}

/// Proof that a write may emit new-format state (ADR-045 section 14.3):
/// an owner, a binding, or any other field of format level 1.
///
/// It takes BOTH an active marker binding the write's exact scope AND this
/// binary's own compiled-in writer level reaching format level 1
/// ([`BINARY_FORMAT_CAPABILITIES`]). A marker alone is never enough: a
/// marker whose minimums a reader-only binary meets does not let that binary
/// write formats it does not advertise.
///
/// A permit records the exact scope it was issued for, and every consumer
/// checks it against the scope it writes into ([`Self::covers`]). Only the
/// activation check issues one ([`require_new_format_writes`], and crate
/// writers that ran it); it has no public constructor and no `Default`,
/// `Deserialize` or `From` impl, so code outside this crate cannot build
/// one:
///
/// ```compile_fail,E0451
/// use arco_catalog::authz::formats::NewFormatPermit;
/// let scope = arco_core::AuthorityScope::workspace("acme", "analytics").unwrap();
/// let _forged = NewFormatPermit { scope };
/// ```
///
/// ```compile_fail,E0425
/// use arco_catalog::authz::formats::{FormatCapabilities, FormatGate};
/// let scope = arco_core::AuthorityScope::workspace("acme", "analytics").unwrap();
/// // Caller-supplied capabilities exist only in this crate's own tests.
/// let _forged = arco_catalog::authz::formats::new_format_permit_with(
///     &FormatGate::PreMarker,
///     &scope,
///     FormatCapabilities::new(1, 1),
/// );
/// ```
///
/// ```compile_fail,E0603
/// use arco_catalog::authz::formats::FormatGate;
/// let scope = arco_core::AuthorityScope::workspace("acme", "analytics").unwrap();
/// // A gate is constructible, but only crate writers turn one into a permit.
/// let _forged = arco_catalog::authz::formats::new_format_permit(&FormatGate::PreMarker, &scope);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewFormatPermit {
    scope: AuthorityScope,
}

impl NewFormatPermit {
    /// The exact scope the permit was issued for.
    #[must_use]
    pub const fn scope(&self) -> &AuthorityScope {
        &self.scope
    }

    /// Whether the permit covers a write into `scope`.
    #[must_use]
    pub fn covers(&self, scope: &AuthorityScope) -> bool {
        &self.scope == scope
    }

    /// Whether the permit covers a write into the scope `bound` names.
    #[must_use]
    pub fn covers_bound(&self, bound: &BoundScope) -> bool {
        BoundScope::from_authority_scope(&self.scope).is_ok_and(|scope| &scope == bound)
    }

    /// Requires the permit to cover a write into `scope`.
    ///
    /// # Errors
    ///
    /// Returns an unsupported-format error for a permit issued for another
    /// scope.
    pub fn require_covers(&self, scope: &AuthorityScope) -> Result<()> {
        if self.covers(scope) {
            Ok(())
        } else {
            Err(foreign_permit())
        }
    }
}

fn foreign_permit() -> CatalogError {
    CatalogError::UnsupportedAuthorityFormat {
        message: "a new-format permit covers only the scope it was issued for".into(),
    }
}

/// Issues the permit for a write into `scope`, whose activation check gave
/// `gate`, by a binary with `binary` capabilities: the marker must be active
/// and bind `scope` exactly, and the binary must write format level 1.
fn issue_permit_with(
    gate: &FormatGate,
    scope: &AuthorityScope,
    binary: FormatCapabilities,
) -> Option<NewFormatPermit> {
    if binary.writer < ADR045_FORMAT_LEVEL_1 {
        return None;
    }
    let FormatGate::Active(marker) = gate else {
        return None;
    };
    let bound = BoundScope::from_authority_scope(scope).ok()?;
    (marker.scope == bound).then(|| NewFormatPermit {
        scope: scope.clone(),
    })
}

/// The permit for a write into `scope` by this binary, from the gate the
/// activation check returned for that scope. Crate-private: only writers
/// that ran the activation check themselves call it.
pub(crate) fn new_format_permit(
    gate: &FormatGate,
    scope: &AuthorityScope,
) -> Option<NewFormatPermit> {
    issue_permit_with(gate, scope, BINARY_FORMAT_CAPABILITIES)
}

/// Test-only: the permit a binary with `binary` capabilities would get.
#[cfg(test)]
pub(crate) fn new_format_permit_with(
    gate: &FormatGate,
    scope: &AuthorityScope,
    binary: FormatCapabilities,
) -> Option<NewFormatPermit> {
    issue_permit_with(gate, scope, binary)
}

/// Test-only: a permit for `scope`, as if the activation check passed there.
#[cfg(test)]
pub(crate) fn test_permit(scope: &AuthorityScope) -> NewFormatPermit {
    NewFormatPermit {
        scope: scope.clone(),
    }
}

/// A replay binding that a new-format write may persist: built only with a
/// [`NewFormatPermit`] for the binding's own scope.
///
/// Every store that persists a binding (legacy catalog idempotency markers,
/// Iceberg multi-table transaction records) takes one of these, never a bare
/// [`ReplayBinding`], so a binding never reaches storage without the
/// activation check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermittedBinding {
    binding: ReplayBinding,
    permit: NewFormatPermit,
}

impl PermittedBinding {
    /// Pairs `binding` with `permit`.
    ///
    /// # Errors
    ///
    /// Returns an unsupported-format error when the permit was issued for
    /// another scope than the binding's.
    pub fn new(binding: ReplayBinding, permit: &NewFormatPermit) -> Result<Self> {
        if !permit.covers_bound(&binding.scope) {
            return Err(foreign_permit());
        }
        Ok(Self {
            binding,
            permit: permit.clone(),
        })
    }

    /// The binding.
    #[must_use]
    pub const fn binding(&self) -> &ReplayBinding {
        &self.binding
    }

    /// The permit the binding was admitted with.
    #[must_use]
    pub const fn permit(&self) -> &NewFormatPermit {
        &self.permit
    }

    /// The binding and its permit, for a store that records both.
    #[must_use]
    pub fn into_parts(self) -> (ReplayBinding, NewFormatPermit) {
        (self.binding, self.permit)
    }
}

/// Requires a [`NewFormatPermit`] for a write that emits new-format state.
///
/// This binary's writer level is checked first, without any I/O: a binary
/// that does not advertise format level 1 never writes it, whatever the
/// marker says.
///
/// # Errors
///
/// Returns an unsupported-format error when this binary does not write
/// format level 1 or the scope has no marker, and the activation check's
/// refusal otherwise.
pub async fn require_new_format_writes(storage: &ScopedStorage) -> Result<NewFormatPermit> {
    if BINARY_FORMAT_CAPABILITIES.writer < ADR045_FORMAT_LEVEL_1 {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: "this binary does not write ADR-045 format level 1".into(),
        });
    }
    let gate = load_format_gate(storage, FormatAccess::Write).await?;
    new_format_permit(&gate, storage.scope()).ok_or_else(|| {
        CatalogError::UnsupportedAuthorityFormat {
            message: "new-format catalog state requires the scope's format-capability marker"
                .into(),
        }
    })
}

/// The new-format permit for a write into `storage`'s scope, from the write
/// activation check: `Some` when the scope's marker is active and this
/// binary writes format level 1, `None` before the marker.
///
/// # Errors
///
/// Returns the write activation check's refusal (an invalid or foreign
/// marker, or one above this binary's levels).
pub async fn new_format_permit_if_active(
    storage: &ScopedStorage,
) -> Result<Option<NewFormatPermit>> {
    let gate = load_format_gate(storage, FormatAccess::Write).await?;
    Ok(new_format_permit(&gate, storage.scope()))
}

/// The write-path check for a ledger payload that needs format level `level`.
///
/// The level comes from the payload's typed
/// [`crate::tier1_events::LedgerPayloadFormat`] classification. The
/// activation check always runs; a level above the old formats also needs a
/// [`NewFormatPermit`] for this storage's scope, and a level this binary does
/// not know is refused.
///
/// # Errors
///
/// Returns the activation check's refusal, or an unsupported-format error
/// for a new-format payload without a permit or of an unknown level.
pub async fn admit_write_level(storage: &ScopedStorage, level: u32) -> Result<()> {
    let gate = load_format_gate(storage, FormatAccess::Write).await?;
    if level == 0 {
        return Ok(());
    }
    if level > ADR045_FORMAT_LEVEL_1 {
        return Err(CatalogError::UnsupportedAuthorityFormat {
            message: format!("ledger payload format level {level} is unknown to this binary"),
        });
    }
    new_format_permit(&gate, storage.scope())
        .map(|_| ())
        .ok_or_else(|| CatalogError::UnsupportedAuthorityFormat {
            message: "an owned catalog record needs the scope's format-capability marker and a binary that writes format level 1".into(),
        })
}

/// Publishes a marker with `DoesNotExist`.
///
/// Only the offline bootstrap and cutover tooling calls this; no request
/// path does. It exists only with the `format-marker-admin` feature (or in
/// this crate's tests). The normal build of the binary packages, alone or
/// together and with any of their own features, never selects that
/// feature, and the release image builds only those packages, which the
/// storage access contract test checks; test builds and a
/// `--workspace --all-features` build do select it. Republishing the
/// identical marker is idempotent.
/// A different existing marker is never replaced.
///
/// # Errors
///
/// Returns a validation error when the marker binds another scope than the
/// storage, or when a different marker already exists, and a storage error
/// when the write fails.
#[cfg(any(test, feature = "format-marker-admin"))]
pub async fn publish_format_marker(
    storage: &ScopedStorage,
    marker: &FormatCapabilityMarkerV1,
) -> Result<()> {
    use arco_core::storage::{WritePrecondition, WriteResult};

    let bytes = marker.encode()?;
    FormatCapabilityMarkerV1::decode(&bytes)?;
    if !marker.scope.is(storage.scope()) {
        return Err(FormatGateError::ScopeMismatch.into());
    }
    match storage
        .put_raw(
            FORMAT_MARKER_PATH,
            bytes.clone(),
            WritePrecondition::DoesNotExist,
        )
        .await?
    {
        WriteResult::Success { .. } => Ok(()),
        WriteResult::PreconditionFailed { .. } => {
            if load_format_marker(storage).await?.as_ref() == Some(marker) {
                Ok(())
            } else {
                Err(CatalogError::PreconditionFailed {
                    message: "a different format-capability marker already exists".into(),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arco_core::storage::{MemoryBackend, WritePrecondition, WriteResult};
    use bytes::Bytes;

    use super::*;

    fn attestation() -> MarkerAttestation {
        MarkerAttestation {
            attested_by: "operator".into(),
            drain_attestation: "drained old writers".into(),
            attested_at_ms: 1,
        }
    }

    fn workspace() -> AuthorityScope {
        AuthorityScope::workspace("acme", "analytics").expect("scope")
    }

    fn storage(backend: Arc<MemoryBackend>, workspace: &str) -> ScopedStorage {
        ScopedStorage::new(backend, "acme", workspace).expect("storage")
    }

    #[test]
    fn no_marker_is_pre_marker_for_reads_and_writes() {
        for access in [FormatAccess::Read, FormatAccess::Write] {
            assert_eq!(
                activation_check(None, &workspace(), BINARY_FORMAT_CAPABILITIES, access),
                Ok(FormatGate::PreMarker)
            );
        }
    }

    #[test]
    fn the_marker_must_bind_the_exact_scope() {
        let marker = FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        let binary = FormatCapabilities::new(1, 1);
        assert!(
            activation_check(
                Some(marker.clone()),
                &workspace(),
                binary,
                FormatAccess::Write
            )
            .expect("same scope")
            .is_active()
        );
        for other in [
            AuthorityScope::workspace("acme", "other").expect("scope"),
            AuthorityScope::workspace("other", "analytics").expect("scope"),
            AuthorityScope::metastore("acme", "analytics").expect("scope"),
        ] {
            assert_eq!(
                activation_check(Some(marker.clone()), &other, binary, FormatAccess::Read),
                Err(FormatGateError::ScopeMismatch)
            );
        }
    }

    #[test]
    fn the_binary_must_meet_the_marker_minimums() {
        let marker = FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        assert_eq!(
            activation_check(
                Some(marker.clone()),
                &workspace(),
                FormatCapabilities::new(0, 0),
                FormatAccess::Read
            ),
            Err(FormatGateError::ReaderCapability {
                required: 1,
                supported: 0
            })
        );
        // A reader-only binary decodes level 1 but writes nothing new: it reads
        // a scope with a marker and refuses to write there.
        assert!(
            activation_check(
                Some(marker.clone()),
                &workspace(),
                READER_ONLY_FORMAT_CAPABILITIES,
                FormatAccess::Read
            )
            .expect("reader")
            .is_active()
        );
        let refused = activation_check(
            Some(marker.clone()),
            &workspace(),
            READER_ONLY_FORMAT_CAPABILITIES,
            FormatAccess::Write,
        )
        .expect_err("writer below minimum");
        assert_eq!(refused.code(), "format_writer_capability_insufficient");
        // This binary writes level 1.
        assert!(
            activation_check(
                Some(marker),
                &workspace(),
                BINARY_FORMAT_CAPABILITIES,
                FormatAccess::Write
            )
            .expect("writer")
            .is_active()
        );
    }

    #[test]
    fn decode_refuses_unknown_versions_fields_and_incoherent_markers() {
        let marker = FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        let value = serde_json::to_value(&marker).expect("encode");
        assert_eq!(
            FormatCapabilityMarkerV1::decode(&serde_json::to_vec(&value).expect("bytes")),
            Ok(marker)
        );
        let mutations: [fn(&mut serde_json::Value); 6] = [
            |v| v["version"] = 2.into(),
            |v| v["extra"] = true.into(),
            |v| v["minimum"]["reader"] = 0.into(),
            |v| v["attestation"]["drainAttestation"] = "".into(),
            |v| v["mode"] = serde_json::json!({"kind": "recovery", "reason": ""}),
            |v| v["scope"]["tenantId"] = "Bad/Tenant".into(),
        ];
        for mutate in mutations {
            let mut bad = value.clone();
            mutate(&mut bad);
            let error = FormatCapabilityMarkerV1::decode(&serde_json::to_vec(&bad).expect("bytes"))
                .expect_err("invalid marker");
            assert_eq!(error.code(), "format_marker_invalid");
        }
    }

    #[tokio::test]
    async fn markers_publish_once_and_gate_only_their_own_scope() {
        let backend = Arc::new(MemoryBackend::new());
        let analytics = storage(backend.clone(), "analytics");
        let other = storage(backend, "other");
        assert_eq!(
            load_format_gate(&analytics, FormatAccess::Write)
                .await
                .expect("gate"),
            FormatGate::PreMarker
        );

        let marker = FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        assert!(
            publish_format_marker(&other, &marker).await.is_err(),
            "a marker is published only into its own scope"
        );
        publish_format_marker(&analytics, &marker)
            .await
            .expect("publish");
        publish_format_marker(&analytics, &marker)
            .await
            .expect("identical republish is idempotent");
        let replacement =
            FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        assert!(
            publish_format_marker(&analytics, &replacement)
                .await
                .is_err(),
            "a different marker is never replaced"
        );

        assert_eq!(
            load_format_marker(&analytics).await.expect("load"),
            Some(marker)
        );
        assert!(
            load_format_gate(&analytics, FormatAccess::Read)
                .await
                .expect("reader gate")
                .is_active()
        );
        assert!(
            load_format_gate(&analytics, FormatAccess::Write)
                .await
                .expect("writer gate")
                .is_active()
        );
        assert_eq!(
            load_format_gate(&other, FormatAccess::Write)
                .await
                .expect("other scope gate"),
            FormatGate::PreMarker
        );
    }

    /// P2a review round 2 (blocker 1): a new-format write needs BOTH an
    /// active marker AND the binary's own writer level. A marker whose
    /// minimums a reader-only binary meets does not let it write.
    #[test]
    fn a_permit_needs_an_active_marker_and_the_binarys_writer_level() {
        let permissive = activation_check(
            Some(FormatCapabilityMarkerV1 {
                minimum: FormatCapabilities::new(1, 0),
                ..FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker")
            }),
            &workspace(),
            READER_ONLY_FORMAT_CAPABILITIES,
            FormatAccess::Write,
        )
        .expect("a reader-only binary meets (1, 0)");
        assert!(permissive.is_active());
        assert!(
            new_format_permit_with(&permissive, &workspace(), READER_ONLY_FORMAT_CAPABILITIES)
                .is_none()
        );
        let permit =
            new_format_permit_with(&permissive, &workspace(), FormatCapabilities::new(1, 1))
                .expect("a level 1 writer gets a permit under the same marker");
        assert_eq!(permit.scope(), &workspace());
        assert!(
            new_format_permit_with(
                &FormatGate::PreMarker,
                &workspace(),
                FormatCapabilities::new(1, 1)
            )
            .is_none()
        );
    }

    /// P2a review round 3 (blocker 1): a permit records the exact scope it
    /// was issued for. A gate whose marker binds scope A issues nothing for
    /// scope B, and a permit for A is refused wherever B is written: the
    /// snapshot writer, a binding, and `require_covers`.
    #[tokio::test]
    async fn a_permit_for_one_scope_is_refused_for_another() {
        let other = AuthorityScope::workspace("acme", "other").expect("scope");
        let gate = FormatGate::Active(Box::new(
            FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker"),
        ));
        assert!(new_format_permit_with(&gate, &other, FormatCapabilities::new(1, 1)).is_none());
        let permit = new_format_permit_with(&gate, &workspace(), FormatCapabilities::new(1, 1))
            .expect("permit");
        assert!(permit.covers(&workspace()));
        assert!(!permit.covers(&other));
        assert!(permit.require_covers(&other).is_err());

        let binding =
            ReplayBinding::new(&other, "alice", "create_catalog", "digest").expect("binding");
        assert!(PermittedBinding::new(binding, &permit).is_err());

        let other_storage = storage(Arc::new(MemoryBackend::new()), "other");
        let state = crate::state::CatalogState {
            namespaces: vec![crate::parquet_util::NamespaceRecord {
                id: "ns".into(),
                catalog_id: None,
                name: "owned".into(),
                description: None,
                storage_root: None,
                properties_json: None,
                created_at: 1,
                updated_at: 1,
                owner_principal_id: Some("alice".into()),
            }],
            ..crate::state::CatalogState::default()
        };
        assert!(matches!(
            crate::tier1_snapshot::write_catalog_snapshot(&other_storage, 1, &state, Some(&permit))
                .await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
        assert!(
            other_storage.list("").await.expect("list").is_empty(),
            "nothing is written"
        );
    }

    /// This binary writes level 1 (the writer commit): it gets a permit
    /// under an active marker for its scope, and none before the marker.
    #[tokio::test]
    async fn this_binary_gets_a_permit_only_under_an_active_marker() {
        assert_eq!(
            BINARY_FORMAT_CAPABILITIES,
            FormatCapabilities::new(ADR045_FORMAT_LEVEL_1, ADR045_FORMAT_LEVEL_1)
        );
        let backend = Arc::new(MemoryBackend::new());
        let analytics = storage(backend, "analytics");
        let error = require_new_format_writes(&analytics)
            .await
            .expect_err("no marker, no permit");
        assert!(
            error
                .to_string()
                .contains("requires the scope's format-capability marker"),
            "{error}"
        );
        let mut marker =
            FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        marker.minimum = FormatCapabilities::new(1, 0);
        publish_format_marker(&analytics, &marker)
            .await
            .expect("publish");
        let gate = load_format_gate(&analytics, FormatAccess::Write)
            .await
            .expect("this binary meets (1, 0)");
        assert!(new_format_permit(&gate, analytics.scope()).is_some());
        require_new_format_writes(&analytics)
            .await
            .expect("a permit under the marker");
    }

    /// ADR-045 P2a review round 4 (blocker 5): the ledger write check reads
    /// the payload's declared format level. Level 0 passes the activation
    /// check alone; level 1 needs a permit, which this writer binary holds
    /// only under an active marker; a level this binary does not know is
    /// refused, with or without a marker.
    #[tokio::test]
    async fn ledger_payloads_are_admitted_by_their_declared_format_level() {
        let analytics = storage(Arc::new(MemoryBackend::new()), "analytics");
        admit_write_level(&analytics, 0)
            .await
            .expect("old formats before the marker");
        for level in [ADR045_FORMAT_LEVEL_1, ADR045_FORMAT_LEVEL_1 + 1] {
            assert!(matches!(
                admit_write_level(&analytics, level).await,
                Err(CatalogError::UnsupportedAuthorityFormat { .. })
            ));
        }
        let mut marker =
            FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        marker.minimum = FormatCapabilities::new(1, 0);
        publish_format_marker(&analytics, &marker)
            .await
            .expect("publish");
        admit_write_level(&analytics, 0)
            .await
            .expect("old formats under a marker this binary meets");
        admit_write_level(&analytics, ADR045_FORMAT_LEVEL_1)
            .await
            .expect("level 1 with this writer's permit under the marker");
        assert!(matches!(
            admit_write_level(&analytics, ADR045_FORMAT_LEVEL_1 + 1).await,
            Err(CatalogError::UnsupportedAuthorityFormat { .. })
        ));
    }

    /// Refuses every operation on the marker key and serves everything else.
    struct MarkerRefusingBackend {
        inner: Arc<MemoryBackend>,
    }

    impl MarkerRefusingBackend {
        fn refuse(path: &str) -> arco_core::Result<()> {
            if path.ends_with(FORMAT_MARKER_PATH) {
                Err(arco_core::Error::storage("access denied"))
            } else {
                Ok(())
            }
        }
    }

    #[async_trait::async_trait]
    impl arco_core::storage::StorageBackend for MarkerRefusingBackend {
        async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
            Self::refuse(path)?;
            self.inner.get(path).await
        }

        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> arco_core::Result<Bytes> {
            Self::refuse(path)?;
            self.inner.get_range(path, range).await
        }

        async fn put(
            &self,
            path: &str,
            data: Bytes,
            precondition: WritePrecondition,
        ) -> arco_core::Result<WriteResult> {
            Self::refuse(path)?;
            self.inner.put(path, data, precondition).await
        }

        async fn delete(&self, path: &str) -> arco_core::Result<()> {
            Self::refuse(path)?;
            self.inner.delete(path).await
        }

        async fn list(
            &self,
            prefix: &str,
        ) -> arco_core::Result<Vec<arco_core::storage::ObjectMeta>> {
            self.inner.list(prefix).await
        }

        async fn head(
            &self,
            path: &str,
        ) -> arco_core::Result<Option<arco_core::storage::ObjectMeta>> {
            Self::refuse(path)?;
            self.inner.head(path).await
        }

        async fn signed_url(
            &self,
            path: &str,
            expiry: std::time::Duration,
        ) -> arco_core::Result<String> {
            self.inner.signed_url(path, expiry).await
        }
    }

    /// P2a review round 2 (blocker 4): a marker that cannot be read is never
    /// treated as absent. The check fails closed with an error that names
    /// the key, for reads and writes.
    #[tokio::test]
    async fn an_unreadable_marker_fails_closed_and_names_the_key() {
        let restricted = ScopedStorage::new(
            Arc::new(MarkerRefusingBackend {
                inner: Arc::new(MemoryBackend::new()),
            }),
            "acme",
            "analytics",
        )
        .expect("storage");
        for access in [FormatAccess::Read, FormatAccess::Write] {
            let error = load_format_gate(&restricted, access)
                .await
                .expect_err("unreadable marker");
            assert!(
                matches!(&error, CatalogError::FormatMarkerUnreadable { path }
                    if path == FORMAT_MARKER_PATH),
                "{error}"
            );
            assert!(error.to_string().contains(FORMAT_MARKER_PATH));
        }
    }

    #[tokio::test]
    async fn a_marker_copied_into_another_scope_fails_closed() {
        let backend = Arc::new(MemoryBackend::new());
        let analytics = storage(backend.clone(), "analytics");
        let other = storage(backend, "other");
        let marker = FormatCapabilityMarkerV1::new(&workspace(), attestation()).expect("marker");
        publish_format_marker(&analytics, &marker)
            .await
            .expect("publish");
        let bytes = analytics.get_raw(FORMAT_MARKER_PATH).await.expect("bytes");
        other
            .put_raw(FORMAT_MARKER_PATH, bytes, WritePrecondition::None)
            .await
            .expect("copy");
        let error = load_format_gate(&other, FormatAccess::Read)
            .await
            .expect_err("copied marker");
        assert!(error.to_string().contains("format_marker_scope_mismatch"));
    }
}
