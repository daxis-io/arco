//! Read-only evidence for a future offline ADR-045 activation caller.
//!
//! The caller owns approval of the deployment identity projection and of the
//! GCS client environment. Inputs obtained from requests, ordinary migration
//! plans, or the registry itself cannot confer that authority. The entry point
//! stays internal pending those trusted inputs.

use std::collections::HashSet;

use anyhow::{Context, Result, ensure};
use arco_catalog::storage_allocation::{
    ALLOCATION_RECORD, IDENTITY_CLAIM, MAX_RECORD_BYTES as MAX_ALLOCATION_BYTES, verify_ready_claim,
};
use arco_core::canonical_json::to_canonical_bytes;
use arco_core::{AuthorityScope, BoundScope};
use arco_storage::GcsStorageBackend;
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

#[derive(Deserialize)]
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

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum State {
    Steady,
    Transitioning,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Rollout,
    Rollback,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IntendedService {
    service: String,
    image: String,
    revision: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopeGeneration {
    binding: ScopeBinding,
    #[serde(deserialize_with = "canonical_uuid")]
    generation: Uuid,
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
#[derive(Clone, Copy)]
pub struct ExpectedGeneration {
    pub attempt_id: Uuid,
    pub generation: Uuid,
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
            serde_json::from_slice(bytes).context("invalid deployment identity projection")?;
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
                    && name != identity.registry_bucket
                    && scopes.insert(&binding.scope)
                    && operations.insert(binding.allocation_id),
                "invalid or conflicting commissioned workspace binding"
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

    /// Returns the unchanged GCS CAS token for `CURRENT` in the reviewed registry.
    /// It identifies only this snapshot. Any later activation must use it as a
    /// precondition on that same object and separately establish drain authority.
    pub async fn verify(
        &self,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
    ) -> Result<String> {
        self.verify_with(scope, expected, async |bucket, key, limit| {
            let (bytes, meta) = GcsStorageBackend::new(bucket)?
                .get_bounded_with_generation(key, limit)
                .await?;
            Ok((bytes, meta.version))
        })
        .await
    }

    async fn verify_with(
        &self,
        scope: &AuthorityScope,
        expected: ExpectedGeneration,
        read: impl AsyncFn(&str, &str, usize) -> Result<(Bytes, String)>,
    ) -> Result<String> {
        let workspace = scope
            .workspace_id()
            .context("expected a workspace authority scope")?;
        let binding = self
            .identity
            .scopes
            .iter()
            .find(|binding| binding.scope.is(scope))
            .context("workspace is absent from the reviewed deployment identity")?;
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
        self.verify_record(&bytes, binding, expected)?;
        Ok(token)
    }

    fn verify_record(
        &self,
        bytes: &[u8],
        binding: &ScopeBinding,
        expected: ExpectedGeneration,
    ) -> Result<()> {
        ensure!(
            bytes.len() <= MAX_RECORD_BYTES,
            "deployment record is oversized"
        );
        let record: DeploymentRecord =
            serde_json::from_slice(bytes).context("invalid deployment record")?;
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
