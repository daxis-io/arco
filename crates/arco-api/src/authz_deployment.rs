//! Deployment evidence and its registry CAS for a future offline ADR-045 caller.
//!
//! The future offline caller must establish operator approval of the deployment
//! identity projection and GCS configuration, and verify GCS client and credential
//! provenance. Both checks must be independent of incoming requests, migration
//! plans, and registry evidence. Read-only verification accepts caller-configured
//! clients. CAS preparation and hold observation construct bucket-bound clients
//! from explicit production keys.

use std::collections::HashSet;

use anyhow::{Context, Result, ensure};
use arco_catalog::storage_allocation::{
    ALLOCATION_RECORD, CatalogAllocation, IDENTITY_CLAIM, MAX_RECORD_BYTES as MAX_ALLOCATION_BYTES,
    verify_ready_claim,
};
use arco_core::canonical_json::to_canonical_bytes;
use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_core::{AuthorityScope, BoundScope};
use arco_storage_gcs::GcsStorageBackend;
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, de};
use sha2::{Digest, Sha256};
use uuid::Uuid;

mod lifecycle;

const CURRENT: &str = "admin/authz-deployment/current.json";
const MAX_RECORD_BYTES: usize = 64 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdentityProjection {
    version: u32,
    environment: String,
    project: String,
    region: String,
    registry_bucket: String,
    owner: String,
    services: Vec<String>,
    scopes: Vec<ScopeBinding>,
}

#[derive(Clone, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ScopeBinding {
    scope: BoundScope,
    storage_bucket: String,
    #[serde(deserialize_with = "canonical_uuid")]
    allocation_id: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeploymentRecord {
    version: u32,
    identity_sha256: String,
    state: State,
    #[serde(deserialize_with = "canonical_uuid")]
    attempt_id: Uuid,
    operation: Operation,
    intended: Vec<IntendedService>,
    scopes: Vec<ScopeGeneration>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum State {
    Steady,
    Transitioning,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Rollout,
    Rollback,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct IntendedService {
    service: String,
    image: String,
    revision: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ScopeGeneration {
    binding: ScopeBinding,
    #[serde(deserialize_with = "canonical_uuid")]
    generation: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ActivationHoldRecord {
    version: u32,
    state: ActivationHoldState,
    steady: DeploymentRecord,
    hold: ActivationHold,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ActivationHoldState {
    ActivationHold,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ActivationHold {
    #[serde(deserialize_with = "canonical_uuid")]
    activation_attempt_id: Uuid,
    #[serde(deserialize_with = "canonical_uuid")]
    deployment_attempt_id: Uuid,
    target: ScopeGeneration,
    base_registry_generation: String,
    drain_evidence_sha256: String,
}

fn positive_decimal(value: &str) -> bool {
    matches!(value.as_bytes(), [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit))
}

fn lower_hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn decode_wire<T: de::DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T> {
    let decoded: T = serde_json::from_slice(bytes)?;
    // Struct deserialization also accepts positional arrays. The producer's
    // wire requires named JSON objects at every level.
    ensure!(
        serde_json::from_slice::<serde_json::Value>(bytes)? == serde_json::to_value(&decoded)?,
        "deployment evidence does not use the required JSON wire shape"
    );
    Ok(decoded)
}

fn canonical_uuid<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Uuid, D::Error> {
    let wire = String::deserialize(deserializer)?;
    let id = Uuid::parse_str(&wire).map_err(de::Error::custom)?;
    if id.is_nil() || wire != id.hyphenated().to_string() {
        return Err(de::Error::custom("expected a canonical non-nil UUID"));
    }
    Ok(id)
}

fn lower_alphanumeric(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

fn valid_bucket(name: &str) -> bool {
    (3..=222).contains(&name.len())
        && name.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name.ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name
            .bytes()
            .all(|b| lower_alphanumeric(b) || b"._-".contains(&b))
}

fn bucket_name(reference: &str) -> &str {
    reference.strip_prefix("gs://").unwrap_or(reference)
}

fn valid_service(service: &str) -> bool {
    (2..=38).contains(&service.len())
        && service.starts_with(|c: char| c.is_ascii_lowercase())
        && service.ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && service.bytes().all(|b| lower_alphanumeric(b) || b == b'-')
}

fn valid_image(image: &str) -> bool {
    image.split_once("@sha256:").is_some_and(|(name, digest)| {
        name.len() >= 2
            && name.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
            && name
                .bytes()
                .all(|b| lower_alphanumeric(b) || b"./_-".contains(&b))
            && lower_hex_digest(digest)
    })
}

/// A validated projection supplied by the trusted offline caller.
pub struct ReviewedDeployment {
    identity: IdentityProjection,
    digest: String,
}

/// The evidence must name the current attempt and this workspace's generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpectedGeneration {
    pub attempt_id: Uuid,
    pub generation: Uuid,
}

/// Opaque version observed for one object in the reviewed GCS registry.
pub struct ObservedRegistryVersion<'a> {
    bucket: &'a str,
    token: String,
}

impl ObservedRegistryVersion<'_> {
    /// The exact registry bucket and object key this version identifies.
    pub fn object(&self) -> (&str, &'static str) {
        (self.bucket, CURRENT)
    }

    /// The unchanged provider token. A future conditional claim needs separate write authority.
    pub fn as_str(&self) -> &str {
        &self.token
    }
}

struct RegistrySnapshot {
    allocation: CatalogAllocation,
    token: String,
    wire: Bytes,
    record: DeploymentRecord,
}

/// A hold observed for the expected deployment and workspace. The digest names
/// the claimed drain evidence. Drain authenticity, current exclusion, and
/// activation authority remain unverified.
pub struct HeldUnverified {
    pub activation_attempt_id: Uuid,
    pub deployment: ExpectedGeneration,
    pub base_registry_generation: String,
    pub held_registry_generation: String,
    pub drain_evidence_sha256: String,
}

/// A single conditional rewrite of a verified, canonical steady v3 record.
pub struct RegistryCas {
    writer: GcsStorageBackend,
    token: String,
    bytes: Bytes,
}

impl RegistryCas {
    /// The offline caller supplies approved credentials for the reviewed
    /// registry and the workspace's allocated catalog bucket.
    pub(super) async fn prepare(
        reviewed: &ReviewedDeployment,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        registry_key: &str,
        catalog_key: &str,
    ) -> Result<Self> {
        let (writer, catalog) = reviewed.explicit_clients(scope, registry_key, catalog_key)?;
        Self::observe(reviewed, scope, expected, writer, &catalog).await
    }

    async fn observe(
        reviewed: &ReviewedDeployment,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        writer: GcsStorageBackend,
        catalog: &GcsStorageBackend,
    ) -> Result<Self> {
        let snapshot = reviewed
            .read_snapshot(scope, expected, &writer, catalog)
            .await?;
        let canonical = to_canonical_bytes(&snapshot.record)?;
        ensure!(
            canonical.as_slice() == snapshot.wire.as_ref(),
            "deployment record is not canonical JSON"
        );
        Ok(Self {
            writer,
            token: snapshot.token,
            bytes: snapshot.wire,
        })
    }

    /// Rewrites the same validated bytes at the exact observed GCS generation.
    /// A successful rewrite leaves the record steady and grants no rollout
    /// exclusion after the generation advances.
    /// `PreconditionFailed` means this attempt did not apply. An error from
    /// storage leaves the outcome unconfirmed.
    pub(super) async fn compare_and_swap(self) -> Result<WriteResult> {
        self.write(self.bytes.clone()).await
    }

    async fn write(&self, bytes: Bytes) -> Result<WriteResult> {
        self.writer
            .put(
                CURRENT,
                bytes,
                WritePrecondition::MatchesVersion(self.token.clone()),
            )
            .await
            .context("deployment registry CAS could not be confirmed")
    }
}

/// Read evidence for the reviewed deployment and one workspace allocation.
pub struct VerifiedDeployment<'a> {
    registry_version: ObservedRegistryVersion<'a>,
    identity_sha256: &'a str,
    allocation: CatalogAllocation,
    expected: ExpectedGeneration,
}

impl VerifiedDeployment<'_> {
    /// The exact ready workspace allocation corroborated by the local claim.
    pub fn allocation(&self) -> &CatalogAllocation {
        &self.allocation
    }

    /// The attempt and workspace generation checked against the steady record.
    pub fn deployment(&self) -> ExpectedGeneration {
        self.expected
    }

    /// The digest of the reviewed deployment identity projection.
    pub fn identity_sha256(&self) -> &str {
        self.identity_sha256
    }

    /// The registry object version from the same bounded read as the record.
    pub fn registry_version(&self) -> &ObservedRegistryVersion<'_> {
        &self.registry_version
    }
}

impl ReviewedDeployment {
    /// The caller must source these bytes from the approved deployment
    /// configuration. This checks projection syntax and computes its v3
    /// identity, while approval itself belongs to the caller.
    pub fn from_reviewed_projection(bytes: &[u8]) -> Result<Self> {
        ensure!(
            bytes.len() <= MAX_RECORD_BYTES,
            "deployment identity projection is oversized"
        );
        let mut identity: IdentityProjection =
            decode_wire(bytes).context("invalid deployment identity projection")?;
        ensure!(
            identity.version == 1
                && matches!(identity.environment.as_str(), "dev" | "staging")
                && valid_bucket(&identity.registry_bucket),
            "unsupported deployment identity"
        );
        ensure!(
            (6..=30).contains(&identity.project.len())
                && identity
                    .project
                    .starts_with(|c: char| c.is_ascii_lowercase())
                && identity
                    .project
                    .ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                && identity
                    .project
                    .bytes()
                    .all(|b| lower_alphanumeric(b) || b == b'-')
                && identity.region.len() >= 3
                && identity
                    .region
                    .starts_with(|c: char| c.is_ascii_lowercase())
                && identity.region.ends_with(|c: char| c.is_ascii_digit())
                && identity
                    .region
                    .bytes()
                    .all(|b| lower_alphanumeric(b) || b == b'-')
                && (1..=63).contains(&identity.owner.len())
                && identity
                    .owner
                    .starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                && identity
                    .owner
                    .ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                && identity
                    .owner
                    .bytes()
                    .all(|b| lower_alphanumeric(b) || b"-_".contains(&b)),
            "malformed deployment identity"
        );

        identity.services.sort_unstable();
        ensure!(
            !identity.services.is_empty()
                && identity.services.iter().all(|name| valid_service(name))
                && identity
                    .services
                    .windows(2)
                    .all(|pair| pair.first() != pair.last()),
            "invalid commissioned services"
        );

        let mut scopes = HashSet::new();
        let mut operations = HashSet::new();
        ensure!(!identity.scopes.is_empty(), "missing commissioned scopes");
        for binding in &identity.scopes {
            let name = bucket_name(&binding.storage_bucket);
            ensure!(
                binding.scope.authority_scope()?.workspace_id().is_some()
                    && valid_bucket(name)
                    && name != identity.registry_bucket,
                "invalid commissioned workspace binding"
            );
            ensure!(
                scopes.insert(&binding.scope),
                "duplicate commissioned workspace scope"
            );
            ensure!(
                operations.insert(binding.allocation_id),
                "duplicate commissioned allocation operation"
            );
        }
        // Validated identity strings are ASCII. Canonical object key order and
        // compact encoding match the producer's sorted JSON projection.
        let mut keyed = identity
            .scopes
            .into_iter()
            .map(|scope| Ok((to_canonical_bytes(&scope)?, scope)))
            .collect::<Result<Vec<_>>>()?;
        keyed.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        identity.scopes = keyed.into_iter().map(|(_, scope)| scope).collect();
        let digest = hex::encode(Sha256::digest(to_canonical_bytes(&identity)?));
        Ok(Self { identity, digest })
    }

    /// Reads evidence for one commissioned workspace. The offline caller must
    /// supply trusted clients for the reviewed registry and this workspace.
    /// The result identifies one snapshot and carries no drain authority.
    pub async fn verify<'a>(
        &'a self,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        registry: &GcsStorageBackend,
        catalog: &GcsStorageBackend,
    ) -> Result<VerifiedDeployment<'a>> {
        let snapshot = self
            .read_snapshot(scope, expected, registry, catalog)
            .await?;
        Ok(VerifiedDeployment {
            registry_version: ObservedRegistryVersion {
                bucket: &self.identity.registry_bucket,
                token: snapshot.token,
            },
            identity_sha256: &self.digest,
            allocation: snapshot.allocation,
            expected,
        })
    }

    async fn read_snapshot(
        &self,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        registry: &GcsStorageBackend,
        catalog: &GcsStorageBackend,
    ) -> Result<RegistrySnapshot> {
        let binding = self.binding_for(scope)?;
        let (allocation, wire, token) = self
            .read_evidence(scope, binding, registry, catalog)
            .await?;
        let record = self.verify_record(&wire, binding, expected)?;
        Ok(RegistrySnapshot {
            allocation,
            token,
            wire,
            record,
        })
    }

    /// Observe one hold for the expected workspace and deployment using the
    /// caller's approved credential provenance and reviewed deployment identity.
    pub(super) async fn read_activation_hold(
        &self,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        registry_key: &str,
        catalog_key: &str,
    ) -> Result<HeldUnverified> {
        let (registry, catalog) = self.explicit_clients(scope, registry_key, catalog_key)?;
        self.observe_activation_hold(scope, expected, &registry, &catalog)
            .await
    }

    async fn observe_activation_hold(
        &self,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        registry: &GcsStorageBackend,
        catalog: &GcsStorageBackend,
    ) -> Result<HeldUnverified> {
        let binding = self.binding_for(scope)?;
        let (_, bytes, token) = self
            .read_evidence(scope, binding, registry, catalog)
            .await?;
        self.verify_hold(binding, expected, &bytes, &token)
    }

    fn verify_hold(
        &self,
        binding: &ScopeBinding,
        expected: ExpectedGeneration,
        bytes: &[u8],
        token: &str,
    ) -> Result<HeldUnverified> {
        ensure!(
            bytes.len() <= MAX_RECORD_BYTES,
            "activation hold is oversized"
        );
        let record: ActivationHoldRecord =
            decode_wire(bytes).context("invalid activation hold record")?;
        ensure!(record.version == 4, "unsupported activation hold version");
        // This comparison also covers the exact nested v3 bytes and array order.
        ensure!(
            to_canonical_bytes(&record)?.as_slice() == bytes,
            "activation hold is not canonical JSON"
        );
        self.verify_steady(&record.steady, binding, expected)?;

        let hold = record.hold;
        ensure!(
            hold.deployment_attempt_id == record.steady.attempt_id,
            "activation hold references a different deployment attempt"
        );
        // The steady verifier already proved this exact binding and generation
        // occur once, among the complete set of enrolled scopes.
        ensure!(
            &hold.target.binding == binding && hold.target.generation == expected.generation,
            "activation hold targets a different workspace binding or generation"
        );
        let held_registry_generation = GcsStorageBackend::observed_generation(token)
            .context("missing observed hold generation")?;
        ensure!(
            positive_decimal(&hold.base_registry_generation)
                && positive_decimal(&held_registry_generation)
                && hold.base_registry_generation != held_registry_generation,
            "invalid activation hold registry generations"
        );
        ensure!(
            lower_hex_digest(&hold.drain_evidence_sha256),
            "invalid activation hold evidence digest"
        );

        Ok(HeldUnverified {
            activation_attempt_id: hold.activation_attempt_id,
            deployment: expected,
            base_registry_generation: hold.base_registry_generation,
            held_registry_generation,
            drain_evidence_sha256: hold.drain_evidence_sha256,
        })
    }

    fn explicit_clients(
        &self,
        scope: &AuthorityScope,
        registry_key: &str,
        catalog_key: &str,
    ) -> Result<(GcsStorageBackend, GcsStorageBackend)> {
        let binding = self.binding_for(scope)?;
        let registry = GcsStorageBackend::with_service_account_key(
            &self.identity.registry_bucket,
            registry_key,
        )
        .context("construct reviewed registry client")?;
        let catalog = GcsStorageBackend::with_service_account_key(
            bucket_name(&binding.storage_bucket),
            catalog_key,
        )
        .context("construct reviewed workspace reader")?;
        Ok((registry, catalog))
    }

    async fn read_evidence(
        &self,
        scope: &AuthorityScope,
        binding: &ScopeBinding,
        registry: &GcsStorageBackend,
        catalog: &GcsStorageBackend,
    ) -> Result<(CatalogAllocation, Bytes, String)> {
        ensure!(
            registry.bucket_name() == self.identity.registry_bucket,
            "registry client differs from the reviewed deployment binding"
        );
        ensure!(
            catalog.bucket_name() == bucket_name(&binding.storage_bucket),
            "catalog client differs from the reviewed workspace binding"
        );
        let workspace = scope
            .workspace_id()
            .context("expected a workspace authority scope")?;
        let prefix = scope.prefix();
        let (allocation, _) = registry
            .get_bounded_with_generation(
                &format!("{prefix}/{ALLOCATION_RECORD}"),
                MAX_ALLOCATION_BYTES,
            )
            .await
            .context("read independent workspace allocation")?;
        let (claim, _) = catalog
            .get_bounded_with_generation(
                &format!("{prefix}/{IDENTITY_CLAIM}"),
                MAX_ALLOCATION_BYTES,
            )
            .await
            .context("read workspace identity claim")?;
        let allocation = verify_ready_claim(&allocation, &claim)?;
        ensure!(
            allocation.tenant == scope.tenant_id()
                && allocation.workspace == workspace
                && allocation.storage_bucket == binding.storage_bucket
                && allocation.operation_id == binding.allocation_id,
            "workspace allocation differs from the reviewed deployment binding"
        );

        let (bytes, meta) = registry
            .get_bounded_with_generation(CURRENT, MAX_RECORD_BYTES)
            .await
            .context("read current deployment with its GCS generation")?;
        Ok((allocation, bytes, meta.version))
    }

    fn binding_for(&self, scope: &AuthorityScope) -> Result<&ScopeBinding> {
        ensure!(
            scope.workspace_id().is_some(),
            "expected a workspace authority scope"
        );
        self.identity
            .scopes
            .iter()
            .find(|binding| binding.scope.is(scope))
            .context("workspace is absent from the reviewed deployment identity")
    }

    fn verify_record(
        &self,
        bytes: &[u8],
        binding: &ScopeBinding,
        expected: ExpectedGeneration,
    ) -> Result<DeploymentRecord> {
        ensure!(
            bytes.len() <= MAX_RECORD_BYTES,
            "deployment record is oversized"
        );
        let record: DeploymentRecord = decode_wire(bytes).context("invalid deployment record")?;
        self.verify_steady(&record, binding, expected)?;
        Ok(record)
    }

    fn verify_steady(
        &self,
        record: &DeploymentRecord,
        binding: &ScopeBinding,
        expected: ExpectedGeneration,
    ) -> Result<()> {
        ensure!(record.version == 3, "unsupported deployment record version");
        ensure!(
            record.identity_sha256 == self.digest,
            "unreviewed deployment identity"
        );
        ensure!(record.state == State::Steady, "deployment is busy");
        ensure!(
            record.attempt_id == expected.attempt_id,
            "stale deployment attempt"
        );

        let intended: HashSet<_> = record.intended.iter().map(|item| &item.service).collect();
        ensure!(
            record.intended.len() == self.identity.services.len()
                && self
                    .identity
                    .services
                    .iter()
                    .all(|service| intended.contains(service)),
            "intended services differ from the reviewed deployment"
        );
        let suffix = record.attempt_id.simple().to_string();
        let suffix = suffix
            .get(..24)
            .context("invalid deployment attempt suffix")?;
        for item in &record.intended {
            let revision_suffix = item
                .revision
                .strip_prefix(&item.service)
                .and_then(|revision| revision.strip_prefix('-'));
            ensure!(
                valid_image(&item.image)
                    && item.revision.len() <= 63
                    && revision_suffix.is_some_and(|rev| {
                        rev.ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                            && rev.bytes().all(|b| lower_alphanumeric(b) || b == b'-')
                            && (record.operation == Operation::Rollback || rev == suffix)
                    }),
                "invalid immutable deployment target"
            );
        }

        let recorded: HashSet<_> = record.scopes.iter().map(|entry| &entry.binding).collect();
        let generations: HashSet<_> = record.scopes.iter().map(|entry| entry.generation).collect();
        ensure!(
            record.scopes.len() == self.identity.scopes.len()
                && generations.len() == record.scopes.len()
                && self
                    .identity
                    .scopes
                    .iter()
                    .all(|scope| recorded.contains(scope)),
            "ambiguous or changed deployment scope bindings"
        );
        ensure!(
            record
                .scopes
                .iter()
                .any(|entry| &entry.binding == binding && entry.generation == expected.generation),
            "stale workspace deployment generation"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests;
