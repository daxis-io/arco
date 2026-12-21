//! Deployment evidence and its registry CAS for a future offline ADR-045 caller.
//!
//! The future offline caller must establish operator approval of the deployment
//! identity projection and GCS configuration, and verify GCS client and credential
//! provenance. Both checks must be independent of incoming requests, migration
//! plans, and registry evidence. Read-only verification accepts caller-configured
//! clients. Preparing a CAS constructs its own clients from explicit production keys.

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
            && digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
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
        let binding = reviewed.binding_for(scope)?;
        let writer = GcsStorageBackend::with_service_account_key(
            &reviewed.identity.registry_bucket,
            registry_key,
        )
        .context("construct reviewed registry writer")?;
        let catalog = GcsStorageBackend::with_service_account_key(
            bucket_name(&binding.storage_bucket),
            catalog_key,
        )
        .context("construct reviewed workspace reader")?;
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
        self.writer
            .put(
                CURRENT,
                self.bytes,
                WritePrecondition::MatchesVersion(self.token),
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
        ensure!(
            registry.bucket_name() == self.identity.registry_bucket,
            "registry client differs from the reviewed deployment binding"
        );
        ensure!(
            catalog.bucket_name() == bucket_name(&binding.storage_bucket),
            "catalog client differs from the reviewed workspace binding"
        );
        self.verify_with(scope, binding, expected, async |bucket, key, limit| {
            let client = if bucket == registry.bucket_name() {
                registry
            } else {
                catalog
            };
            let (bytes, meta) = client.get_bounded_with_generation(key, limit).await?;
            Ok((bytes, meta.version))
        })
        .await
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

    async fn verify_with(
        &self,
        scope: &AuthorityScope,
        binding: &ScopeBinding,
        expected: ExpectedGeneration,
        read: impl AsyncFn(&str, &str, usize) -> Result<(Bytes, String)>,
    ) -> Result<RegistrySnapshot> {
        let workspace = scope
            .workspace_id()
            .context("expected a workspace authority scope")?;
        let registry = &self.identity.registry_bucket;
        let prefix = scope.prefix();
        let (allocation, _) = read(
            registry,
            &format!("{prefix}/{ALLOCATION_RECORD}"),
            MAX_ALLOCATION_BYTES,
        )
        .await
        .context("read independent workspace allocation")?;
        let (claim, _) = read(
            bucket_name(&binding.storage_bucket),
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

        let (bytes, token) = read(registry, CURRENT, MAX_RECORD_BYTES)
            .await
            .context("read current deployment with its GCS generation")?;
        let record = self.verify_record(&bytes, binding, expected)?;
        Ok(RegistrySnapshot {
            allocation,
            token,
            wire: bytes,
            record,
        })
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
        Ok(record)
    }
}

#[cfg(test)]
mod tests;
