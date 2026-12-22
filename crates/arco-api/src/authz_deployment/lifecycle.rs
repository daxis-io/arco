//! Unwired activation primitives. The offline caller supplies independent
//! authorization, durable request provenance and dispatch history.

use serde::{Deserialize, Serialize};

use arco_catalog::metastore::ledger::protocol::{
    LEDGER_PROTOCOL_ACTIVATION_PATH, LedgerActivationHold, LedgerDrainAttestation,
    LedgerProtocolActivationV1, MAX_ACTIVATION_BYTES,
};

use super::{
    ActivationHold, ActivationHoldRecord, ActivationHoldState, AuthorityScope, Bytes, CURRENT,
    Context, Digest, ExpectedGeneration, GcsStorageBackend, MAX_RECORD_BYTES, Result,
    ReviewedDeployment, ScopeBinding, ScopeGeneration, Sha256, StorageBackend, Uuid,
    WritePrecondition, WriteResult, decode_wire, ensure, lower_hex_digest, positive_decimal,
    to_canonical_bytes,
};

/// Claims supplied by the trusted caller after independent verification of the
/// original artifact and the ongoing drain. A registry read cannot supply this
/// value. The caller re-establishes these facts on restart and keeps the drain
/// in force through the operation. Every claim here, including the exact ledger
/// attestation, must come from verification of the same artifact.
pub(super) struct VerifiedDrain<'a> {
    pub(super) registry_bucket: &'a str,
    pub(super) identity_sha256: &'a str,
    pub(super) binding: &'a ScopeBinding,
    pub(super) deployment: ExpectedGeneration,
    pub(super) attempt: Uuid,
    pub(super) artifact: &'a [u8],
    pub(super) attestation: &'a LedgerDrainAttestation,
}

pub(super) struct ActivationLifecycle<'a> {
    reviewed: &'a ReviewedDeployment,
    scope: &'a AuthorityScope,
    registry: GcsStorageBackend,
    catalog: GcsStorageBackend,
}

/// Persist the original artifact and these exact bytes with the authorized
/// request before dispatch. Recovery uses those bytes with `observe_hold`.
pub(super) struct PreparedAcquisition {
    wire: Bytes,
    attestation: LedgerDrainAttestation,
}

impl PreparedAcquisition {
    pub(super) fn wire(&self) -> &Bytes {
        &self.wire
    }

    /// Dispatch once. Read back with `observe_hold` even after an acknowledgement.
    pub(super) async fn dispatch(
        self,
        lifecycle: &ActivationLifecycle<'_>,
        drain: &VerifiedDrain<'_>,
    ) -> Result<WriteResult> {
        ensure!(
            drain.attestation == &self.attestation,
            "drain attestation changed since hold preparation"
        );
        let (wire, token) = lifecycle.read_acquisition(drain).await?;
        ensure!(
            wire == self.wire,
            "prepared hold no longer matches current deployment and drain"
        );
        lifecycle.preflight_ledger(drain, &wire).await?;
        lifecycle
            .registry
            .put(CURRENT, self.wire, WritePrecondition::MatchesVersion(token))
            .await
            .context("hold acquisition write could not be confirmed")
    }
}

/// Retain this acknowledgement with the durable release history.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ReleaseReceipt {
    version: u32,
    provenance: LedgerActivationHold,
    resulting_generation: String,
}

impl ReleaseReceipt {
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        Ok(to_canonical_bytes(self)?)
    }

    /// Restore the acknowledged result from trusted durable history.
    pub(super) fn decode_trusted(bytes: &[u8]) -> Result<Self> {
        ensure!(
            bytes.len() <= MAX_RECORD_BYTES,
            "release receipt is oversized"
        );
        let receipt: Self = decode_wire(bytes)?;
        ensure!(
            receipt.version == 1
                && !receipt.provenance.activation_attempt_id.is_nil()
                && lower_hex_digest(&receipt.provenance.hold_sha256)
                && positive_decimal(&receipt.provenance.held_registry_generation)
                && positive_decimal(&receipt.resulting_generation)
                && receipt.provenance.held_registry_generation != receipt.resulting_generation,
            "invalid release acknowledgement"
        );
        Ok(receipt)
    }
}

struct ExactHold {
    provenance: LedgerActivationHold,
    token: String,
    steady: Bytes,
}

fn hold_provenance(attempt: Uuid, wire: &[u8], generation: String) -> LedgerActivationHold {
    LedgerActivationHold {
        activation_attempt_id: attempt,
        hold_sha256: hex::encode(Sha256::digest(wire)),
        held_registry_generation: generation,
    }
}

fn encode_activation(record: &LedgerProtocolActivationV1) -> Result<Bytes> {
    let bytes = record.encode()?;
    ensure!(
        bytes.len() <= MAX_ACTIVATION_BYTES,
        "ledger activation is oversized"
    );
    Ok(bytes)
}

impl<'a> ActivationLifecycle<'a> {
    pub(super) fn new(
        reviewed: &'a ReviewedDeployment,
        scope: &'a AuthorityScope,
        registry_key: &str,
        catalog_key: &str,
    ) -> Result<Self> {
        let (registry, catalog) = reviewed.explicit_clients(scope, registry_key, catalog_key)?;
        Ok(Self {
            reviewed,
            scope,
            registry,
            catalog,
        })
    }

    fn check_drain(&self, drain: &VerifiedDrain<'_>) -> Result<String> {
        ensure!(
            drain.registry_bucket == self.reviewed.identity.registry_bucket
                && drain.identity_sha256 == self.reviewed.digest
                && drain.binding == self.reviewed.binding_for(self.scope)?
                && !drain.attempt.is_nil()
                && !drain.artifact.is_empty(),
            "verified drain does not bind this registry, workspace and attempt"
        );
        // This identity stays stable across different holds for this deployment.
        let deployment_id = hex::encode(Sha256::digest(format!(
            "arco:adr045:ledger-deployment-id:v1\n{}\n{}\n{}\n",
            drain.identity_sha256, drain.deployment.attempt_id, drain.deployment.generation
        )));
        ensure!(
            drain.attestation.deployment_id == format!("adr045-v1:{deployment_id}"),
            "ledger drain names a different deployment"
        );
        ensure!(
            !drain.attestation.attested_by.trim().is_empty()
                && !drain.attestation.statement.trim().is_empty(),
            "ledger drain attestation is incomplete"
        );
        Ok(hex::encode(Sha256::digest(drain.artifact)))
    }

    pub(super) async fn prepare_acquisition(
        &self,
        drain: &VerifiedDrain<'_>,
    ) -> Result<PreparedAcquisition> {
        let (wire, _) = self.read_acquisition(drain).await?;
        self.preflight_ledger(drain, &wire).await?;
        Ok(PreparedAcquisition {
            wire,
            attestation: drain.attestation.clone(),
        })
    }

    async fn read_acquisition(&self, drain: &VerifiedDrain<'_>) -> Result<(Bytes, String)> {
        let digest = self.check_drain(drain)?;
        let snapshot = self
            .reviewed
            .read_snapshot(self.scope, drain.deployment, &self.registry, &self.catalog)
            .await?;
        ensure!(
            to_canonical_bytes(&snapshot.record)?.as_slice() == snapshot.wire.as_ref(),
            "deployment record is not canonical JSON"
        );
        let base = GcsStorageBackend::observed_generation(&snapshot.token)
            .context("missing steady registry generation")?;
        let record = ActivationHoldRecord {
            version: 4,
            state: ActivationHoldState::ActivationHold,
            steady: snapshot.record,
            hold: ActivationHold {
                activation_attempt_id: drain.attempt,
                deployment_attempt_id: drain.deployment.attempt_id,
                target: ScopeGeneration {
                    binding: drain.binding.clone(),
                    generation: drain.deployment.generation,
                },
                base_registry_generation: base,
                drain_evidence_sha256: digest,
            },
        };
        let wire = Bytes::from(to_canonical_bytes(&record)?);
        ensure!(
            wire.len() <= MAX_RECORD_BYTES,
            "activation hold is oversized"
        );
        Ok((wire, snapshot.token))
    }

    async fn preflight_ledger(&self, drain: &VerifiedDrain<'_>, wire: &[u8]) -> Result<()> {
        let previous = self.read_ledger().await?;
        // Reserve the full positive GCS int64 generation width before GCS assigns it.
        let mut candidate = LedgerProtocolActivationV1::for_hold(
            self.scope,
            previous.as_ref().map(|(record, _)| record),
            drain.attestation.clone(),
            hold_provenance(drain.attempt, wire, i64::MAX.to_string()),
        )?;
        // The sign and full width bound any timestamp at actual activation.
        candidate.activated_at_ms = i64::MIN;
        encode_activation(&candidate)?;
        Ok(())
    }

    /// Read-only recovery. Pass the reported or durably recorded held generation
    /// if known. An absent or differing hold leaves an uncertain write unresolved.
    pub(super) async fn observe_hold(
        &self,
        drain: &VerifiedDrain<'_>,
        original: &[u8],
        generation: Option<&str>,
    ) -> Result<String> {
        Ok(self
            .read_hold(drain, original, generation)
            .await?
            .provenance
            .held_registry_generation)
    }

    async fn read_hold(
        &self,
        drain: &VerifiedDrain<'_>,
        original: &[u8],
        generation: Option<&str>,
    ) -> Result<ExactHold> {
        let digest = self.check_drain(drain)?;
        let (_, bytes, token) = self
            .reviewed
            .read_evidence(self.scope, drain.binding, &self.registry, &self.catalog)
            .await?;
        ensure!(
            bytes.as_ref() == original,
            "exact original hold is not current"
        );
        let held = self
            .reviewed
            .verify_hold(drain.binding, drain.deployment, &bytes, &token)?;
        ensure!(
            held.activation_attempt_id == drain.attempt
                && held.drain_evidence_sha256 == digest
                && generation.is_none_or(|expected| expected == held.held_registry_generation),
            "hold attempt, drain or generation changed"
        );
        let record: ActivationHoldRecord = decode_wire(&bytes)?;
        Ok(ExactHold {
            provenance: hold_provenance(drain.attempt, &bytes, held.held_registry_generation),
            token,
            steady: Bytes::from(to_canonical_bytes(&record.steady)?),
        })
    }

    fn ledger_key(&self) -> String {
        format!("{}/{LEDGER_PROTOCOL_ACTIVATION_PATH}", self.scope.prefix())
    }

    async fn read_ledger(&self) -> Result<Option<(LedgerProtocolActivationV1, String)>> {
        match self
            .catalog
            .get_bounded_with_generation(&self.ledger_key(), MAX_ACTIVATION_BYTES)
            .await
        {
            Ok((bytes, meta)) => Ok(Some((
                LedgerProtocolActivationV1::decode(&bytes, self.scope)?,
                meta.version,
            ))),
            Err(arco_core::Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error).context("read ledger activation with its GCS generation"),
        }
    }

    /// Check the exact durable activation. Missing, retired and unrelated
    /// observations grant no authority after a dispatched write.
    pub(super) async fn observe_activation(
        &self,
        drain: &VerifiedDrain<'_>,
        original: &[u8],
        generation: &str,
    ) -> Result<LedgerProtocolActivationV1> {
        let hold = self.read_hold(drain, original, Some(generation)).await?;
        self.require_activation(drain, &hold).await
    }

    async fn require_activation(
        &self,
        drain: &VerifiedDrain<'_>,
        hold: &ExactHold,
    ) -> Result<LedgerProtocolActivationV1> {
        let (record, _) = self
            .read_ledger()
            .await?
            .context("ledger activation is unconfirmed")?;
        ensure!(
            record.is_active()
                && record.activation_hold.as_ref() == Some(&hold.provenance)
                && &record.drain == drain.attestation,
            "ledger activation does not prove this exact hold"
        );
        Ok(record)
    }

    /// Dispatch a ledger activation only as the authorized executor, with no
    /// unresolved prior dispatch. Use `observe_activation` after any response.
    pub(super) async fn activate(
        &self,
        drain: &VerifiedDrain<'_>,
        original: &[u8],
        generation: &str,
    ) -> Result<WriteResult> {
        // Pin the predecessor before checking the hold. A worker paused past
        // release can only send a CAS whose precondition activation consumed.
        let previous = self.read_ledger().await?;
        let hold = self.read_hold(drain, original, Some(generation)).await?;
        let record = LedgerProtocolActivationV1::for_hold(
            self.scope,
            previous.as_ref().map(|(record, _)| record),
            drain.attestation.clone(),
            hold.provenance,
        )?;
        let bytes = encode_activation(&record)?;
        let precondition = previous.map_or(WritePrecondition::DoesNotExist, |(_, token)| {
            WritePrecondition::MatchesVersion(token)
        });
        self.catalog
            .put(&self.ledger_key(), bytes, precondition)
            .await
            .context("ledger activation write could not be confirmed")
    }

    /// Dispatch one release after fresh hold and activation verification. The
    /// caller must have current exclusion and authorize a first dispatch from
    /// its durable history. Never replay an uncertain release.
    pub(super) async fn release(
        &self,
        drain: &VerifiedDrain<'_>,
        original: &[u8],
        generation: &str,
    ) -> Result<ReleaseReceipt> {
        let hold = self.read_hold(drain, original, Some(generation)).await?;
        self.require_activation(drain, &hold).await?;
        // A matching activation consumes every eligible predecessor CAS.
        // The ledger activation key is never deleted or rewound.
        let result = self
            .registry
            .put(
                CURRENT,
                hold.steady,
                WritePrecondition::MatchesVersion(hold.token),
            )
            .await
            .context("hold release write could not be confirmed")?;
        let WriteResult::Success { version } = result else {
            anyhow::bail!("hold release precondition failed");
        };
        let resulting_generation = GcsStorageBackend::observed_generation(&version)
            .context("release acknowledgement lacks a registry generation")?;
        ensure!(
            resulting_generation != generation,
            "release did not advance the registry generation"
        );
        Ok(ReleaseReceipt {
            version: 1,
            provenance: hold.provenance,
            resulting_generation,
        })
    }

    /// Certify only a coherent read at the independently retained generation
    /// from this exact release acknowledgement. Steady bytes alone are insufficient.
    pub(super) async fn confirm_release(
        &self,
        drain: &VerifiedDrain<'_>,
        original: &[u8],
        held_generation: &str,
        receipt: &ReleaseReceipt,
    ) -> Result<()> {
        let digest = self.check_drain(drain)?;
        let record: ActivationHoldRecord = decode_wire(original)?;
        ensure!(
            receipt.provenance.activation_attempt_id == drain.attempt
                && receipt.provenance.hold_sha256 == hex::encode(Sha256::digest(original))
                && receipt.provenance.held_registry_generation == held_generation
                && record.hold.drain_evidence_sha256 == digest,
            "release acknowledgement names a different hold or drain"
        );
        let snapshot = self
            .reviewed
            .read_snapshot(self.scope, drain.deployment, &self.registry, &self.catalog)
            .await?;
        ensure!(
            GcsStorageBackend::observed_generation(&snapshot.token).as_deref()
                == Some(&receipt.resulting_generation)
                && to_canonical_bytes(&record.steady)?.as_slice() == snapshot.wire.as_ref(),
            "exact release generation and steady bytes are unconfirmed"
        );
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn loopback(
        reviewed: &'a ReviewedDeployment,
        scope: &'a AuthorityScope,
        addr: std::net::SocketAddr,
    ) -> Result<Self> {
        Ok(Self {
            reviewed,
            scope,
            registry: GcsStorageBackend::for_loopback_tests(
                &reviewed.identity.registry_bucket,
                addr,
            )?,
            catalog: GcsStorageBackend::for_loopback_tests(
                super::bucket_name(&reviewed.binding_for(scope)?.storage_bucket),
                addr,
            )?,
        })
    }
}
