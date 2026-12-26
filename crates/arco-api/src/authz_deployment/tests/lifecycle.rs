use arco_catalog::metastore::ledger::protocol::{
    LedgerDrainAttestation, LedgerProtocolActivationV1, LedgerProtocolState, retire_ledger_protocol,
};

use super::*;
use crate::authz_deployment::lifecycle::{ActivationLifecycle, ReleaseReceipt, VerifiedDrain};

mod preflight;

const ARTIFACT: &[u8] = b"Unsigned synthetic drain fixture.\n";

struct RequestFixture {
    reviewed: ReviewedDeployment,
    scope: AuthorityScope,
    ledger_drain: LedgerDrainAttestation,
    deployment: ExpectedGeneration,
}

impl RequestFixture {
    fn new(fixture: &Fixture) -> Result<Self> {
        let reviewed = fixture.reviewed()?;
        let deployment = expected()?;
        Ok(Self {
            reviewed,
            scope: AuthorityScope::workspace("tenant-a", "alpha")?,
            ledger_drain: LedgerDrainAttestation {
                attested_by: "synthetic".into(),
                deployment_id:
                    "adr045-v1:e88730259a9ac1609f7519337f8f76b9ba5e0a393fe24da11c8e254e28a7b92b"
                        .into(),
                attested_at_ms: 100,
                statement: "synthetic verified drain".into(),
            },
            deployment,
        })
    }

    fn drain(&self) -> Result<VerifiedDrain<'_>> {
        Ok(VerifiedDrain {
            registry_bucket: REGISTRY,
            identity_sha256: &self.reviewed.digest,
            binding: self.reviewed.binding_for(&self.scope)?,
            deployment: self.deployment,
            attempt: Uuid::parse_str("55555555-5555-4555-8555-555555555555")?,
            artifact: ARTIFACT,
            attestation: &self.ledger_drain,
        })
    }

    fn actor(&self, addr: SocketAddr) -> Result<ActivationLifecycle<'_>> {
        ActivationLifecycle::loopback(&self.reviewed, &self.scope, addr)
    }
}

fn snapshot(state: &RegistryState, read: impl FnOnce(&mut Registry) -> Result<()>) -> Result<()> {
    let mut state = state
        .lock()
        .map_err(|_| anyhow::anyhow!("fixture poisoned"))?;
    read(&mut state.0)
}

fn reply_next(state: &RegistryState, reply: PutReply) -> Result<()> {
    snapshot(state, |storage| {
        storage.next_put = Some(reply);
        Ok(())
    })
}

fn apply_delayed(state: &RegistryState, expected: StatusCode) -> Result<()> {
    snapshot(state, |storage| {
        let request = storage.pending.take().context("delayed request missing")?;
        assert_eq!(
            storage.write(&request, PutReply::Acknowledge).status(),
            expected
        );
        Ok(())
    })
}

fn puts(trace: &[Request]) -> Vec<(&str, Option<&str>)> {
    trace
        .iter()
        .filter(|call| call.method == Method::PUT)
        .map(|call| (call.key.as_str(), call.generation_match.as_deref()))
        .collect()
}

#[tokio::test]
async fn lifecycle_restarts_around_every_transition_and_restores_exact_steady() -> Result<()> {
    let fixture = Fixture::new()?;
    let steady = to_canonical_bytes(&fixture.current)?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let original = acquire.wire().clone();
            let vector =
                include_str!("../synthetic-hold-v4.json").replace("184467440737095516160", "42");
            assert_eq!(original.as_ref(), vector.as_bytes());
            let WriteResult::Success { version } = acquire.dispatch(&actor, &drain).await? else {
                anyhow::bail!("acquisition refused");
            };
            let generation =
                GcsStorageBackend::observed_generation(&version).context("acquire generation")?;
            assert_eq!(
                request
                    .actor(addr)?
                    .observe_hold(&drain, &original, Some(&generation))
                    .await?,
                "43"
            );
            assert!(
                request
                    .actor(addr)?
                    .release(&drain, &original, &generation)
                    .await
                    .is_err()
            );
            assert!(matches!(
                request
                    .actor(addr)?
                    .activate(&drain, &original, &generation)
                    .await?,
                WriteResult::Success { .. }
            ));
            let durable = request
                .actor(addr)?
                .observe_activation(&drain, &original, &generation)
                .await?;
            assert_eq!(durable.version, 3);
            assert_eq!(
                durable
                    .activation_hold
                    .context("durable hold")?
                    .activation_attempt_id,
                drain.attempt
            );
            let receipt = request
                .actor(addr)?
                .release(&drain, &original, &generation)
                .await?;
            request
                .actor(addr)?
                .confirm_release(&drain, &original, &generation, &receipt)
                .await?;
            assert!(
                request
                    .actor(addr)?
                    .release(&drain, &original, &generation)
                    .await
                    .is_err()
            );
            assert!(
                request
                    .actor(addr)?
                    .activate(&drain, &original, &generation)
                    .await
                    .is_err()
            );
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("44"));
                assert_eq!(to_canonical_bytes(&storage.fixture.current)?, steady);
                assert_eq!(storage.ledger.as_ref().context("durable ledger")?.1, "1");
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("42")),
            (ACTIVATION, Some("0")),
            (CURRENT, Some("43"))
        ]
    );
    let restored = trace
        .iter()
        .rev()
        .find(|call| call.method == Method::PUT)
        .context("release PUT")?;
    assert_eq!(restored.body.as_ref(), steady);
    Ok(())
}

#[tokio::test]
async fn competing_rollout_and_rollback_cas_use_the_same_generation() -> Result<()> {
    for operation in ["rollout", "rollback"] {
        for deployment_wins in [true, false] {
            let fixture = Fixture::new()?;
            let request = RequestFixture::new(&fixture)?;
            let drain = request.drain()?;
            let mut transition = fixture.current.clone();
            transition["state"] = json!("transitioning");
            transition["operation"] = json!(operation);
            let (result, trace) = trace_registry_controlled(
                registry(fixture),
                PutReply::Acknowledge,
                async |addr, state| {
                    let acquire = request.actor(addr)?.prepare_acquisition(&drain).await?;
                    let original = acquire.wire().clone();
                    let competing = prepare_loopback_cas(
                        &request.reviewed,
                        &request.scope,
                        request.deployment,
                        addr,
                    )
                    .await?;
                    let bytes = Bytes::from(to_canonical_bytes(&transition)?);
                    let actor = request.actor(addr)?;
                    if deployment_wins {
                        reply_next(&state, PutReply::LoseAndDefer)?;
                        assert!(acquire.dispatch(&actor, &drain).await.is_err());
                        assert!(matches!(
                            competing.write(bytes).await?,
                            WriteResult::Success { .. }
                        ));
                        apply_delayed(&state, StatusCode::PRECONDITION_FAILED)?;
                    } else {
                        assert!(matches!(
                            acquire.dispatch(&actor, &drain).await?,
                            WriteResult::Success { .. }
                        ));
                        assert!(matches!(
                            competing.write(bytes).await?,
                            WriteResult::PreconditionFailed { .. }
                        ));
                    }
                    assert_eq!(
                        request
                            .actor(addr)?
                            .observe_hold(&drain, &original, None)
                            .await
                            .is_ok(),
                        !deployment_wins
                    );
                    snapshot(&state, |storage| {
                        assert_eq!(storage.generation.as_deref(), Some("43"));
                        assert!(storage.ledger.is_none());
                        Ok(())
                    })
                },
            )
            .await?;
            result?;
            assert_eq!(puts(&trace), [(CURRENT, Some("42")), (CURRENT, Some("42"))]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn uncertain_acquisition_requires_exact_authoritative_hold() -> Result<()> {
    for reply in [
        PutReply::LoseBeforeApply,
        PutReply::LoseAfterApply,
        PutReply::LoseAndDefer,
    ] {
        let fixture = Fixture::new()?;
        let request = RequestFixture::new(&fixture)?;
        let drain = request.drain()?;
        let (result, trace) =
            trace_registry_controlled(registry(fixture), reply, async |addr, state| {
                let acquire = request.actor(addr)?.prepare_acquisition(&drain).await?;
                let original = acquire.wire().clone();
                assert!(
                    acquire
                        .dispatch(&request.actor(addr)?, &drain)
                        .await
                        .is_err()
                );
                let observation = request
                    .actor(addr)?
                    .observe_hold(&drain, &original, None)
                    .await;
                if matches!(reply, PutReply::LoseAfterApply) {
                    assert_eq!(observation?, "43");
                } else {
                    assert!(observation.is_err());
                    assert!(
                        request
                            .actor(addr)?
                            .activate(&drain, &original, "43")
                            .await
                            .is_err()
                    );
                }
                if matches!(reply, PutReply::LoseAndDefer) {
                    apply_delayed(&state, StatusCode::OK)?;
                    assert_eq!(
                        request
                            .actor(addr)?
                            .observe_hold(&drain, &original, None)
                            .await?,
                        "43"
                    );
                }
                Ok(())
            })
            .await?;
        result?;
        assert_eq!(puts(&trace), [(CURRENT, Some("42"))]);
    }
    Ok(())
}

#[tokio::test]
async fn uncertain_ledger_writes_cannot_unlock_until_exact_activation_is_observed() -> Result<()> {
    for retired in [false, true] {
        for reply in [
            PutReply::LoseBeforeApply,
            PutReply::LoseAfterApply,
            PutReply::LoseAndDefer,
        ] {
            let fixture = Fixture::new()?;
            let request = RequestFixture::new(&fixture)?;
            let drain = request.drain()?;
            let mut storage = registry(fixture);
            if retired {
                let mut prior = LedgerProtocolActivationV1::first(
                    &request.scope,
                    LedgerDrainAttestation {
                        deployment_id: "earlier deployment".into(),
                        ..request.ledger_drain.clone()
                    },
                )?;
                prior.state = LedgerProtocolState::Retired {
                    retired_by: "synthetic".into(),
                    reason: "rollback".into(),
                    retired_at_ms: 99,
                };
                storage.ledger = Some((prior.encode()?, "8".into()));
            }
            let predecessor = if retired { "8" } else { "0" };
            let (result, trace) =
                trace_registry_controlled(storage, PutReply::Acknowledge, async |addr, state| {
                    let acquire = request.actor(addr)?.prepare_acquisition(&drain).await?;
                    let original = acquire.wire().clone();
                    acquire.dispatch(&request.actor(addr)?, &drain).await?;
                    let generation = request
                        .actor(addr)?
                        .observe_hold(&drain, &original, None)
                        .await?;
                    reply_next(&state, reply)?;
                    assert!(
                        request
                            .actor(addr)?
                            .activate(&drain, &original, &generation)
                            .await
                            .is_err()
                    );
                    if !matches!(reply, PutReply::LoseAfterApply) {
                        assert!(
                            request
                                .actor(addr)?
                                .observe_activation(&drain, &original, &generation)
                                .await
                                .is_err()
                        );
                        assert!(
                            request
                                .actor(addr)?
                                .release(&drain, &original, &generation)
                                .await
                                .is_err()
                        );
                        snapshot(&state, |storage| {
                            assert_eq!(storage.generation.as_deref(), Some("43"));
                            assert_eq!(
                                storage.ledger.as_ref().map(|(_, version)| version.as_str()),
                                retired.then_some("8")
                            );
                            Ok(())
                        })?;
                    }
                    if matches!(reply, PutReply::LoseAndDefer) {
                        apply_delayed(&state, StatusCode::OK)?;
                    }
                    if !matches!(reply, PutReply::LoseBeforeApply) {
                        let activation = request
                            .actor(addr)?
                            .observe_activation(&drain, &original, &generation)
                            .await?;
                        assert_eq!(activation.generation, if retired { 2 } else { 1 });
                        let release = request
                            .actor(addr)?
                            .release(&drain, &original, &generation)
                            .await?;
                        request
                            .actor(addr)?
                            .confirm_release(&drain, &original, "43", &release)
                            .await?;
                    }
                    Ok(())
                })
                .await?;
            result?;
            let mut expected = vec![(CURRENT, Some("42")), (ACTIVATION, Some(predecessor))];
            if !matches!(reply, PutReply::LoseBeforeApply) {
                expected.push((CURRENT, Some("43")));
            }
            assert_eq!(puts(&trace), expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn unrelated_activation_missing_drain_and_replacement_hold_refuse_mutation() -> Result<()> {
    let fixture = Fixture::new()?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let legacy = LedgerProtocolActivationV1::first(&request.scope, request.ledger_drain.clone())?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            assert!(
                actor
                    .prepare_acquisition(&VerifiedDrain {
                        artifact: b"",
                        ..request.drain()?
                    })
                    .await
                    .is_err()
            );
            let acquire = actor.prepare_acquisition(&drain).await?;
            let original = acquire.wire().clone();
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            // The ledger changed after the acquisition preflight.
            snapshot(&state, |storage| {
                storage.ledger = Some((legacy.encode()?, "9".into()));
                Ok(())
            })?;
            assert!(actor.activate(&drain, &original, "43").await.is_err());
            assert!(actor.release(&drain, &original, "43").await.is_err());
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("43"));
                assert_eq!(storage.ledger.as_ref().context("legacy activation")?.1, "9");
                // A newer provider generation containing the same bytes is stale.
                storage.generation = Some("44".into());
                Ok(())
            })?;
            assert!(actor.release(&drain, &original, "43").await.is_err());
            assert!(actor.activate(&drain, &original, "43").await.is_err());
            snapshot(&state, |storage| {
                storage.fixture.current["hold"]["activationAttemptId"] = json!(Uuid::new_v4());
                Ok(())
            })?;
            assert!(actor.observe_hold(&drain, &original, None).await.is_err());
            assert!(actor.release(&drain, &original, "44").await.is_err());
            Ok(())
        },
    )
    .await?;
    result?;
    assert_eq!(puts(&trace), [(CURRENT, Some("42"))]);
    Ok(())
}

#[tokio::test]
async fn uncertain_release_requires_acknowledged_generation_even_if_steady_reappears() -> Result<()>
{
    for reply in [
        PutReply::LoseBeforeApply,
        PutReply::LoseAfterApply,
        PutReply::LoseAndDefer,
    ] {
        let fixture = Fixture::new()?;
        let steady = fixture.current.clone();
        let request = RequestFixture::new(&fixture)?;
        let drain = request.drain()?;
        let (result, trace) = trace_registry_controlled(
            registry(fixture),
            PutReply::Acknowledge,
            async |addr, state| {
                let actor = request.actor(addr)?;
                let acquire = actor.prepare_acquisition(&drain).await?;
                let original = acquire.wire().clone();
                acquire.dispatch(&request.actor(addr)?, &drain).await?;
                actor.activate(&drain, &original, "43").await?;
                reply_next(&state, reply)?;
                assert!(actor.release(&drain, &original, "43").await.is_err());
                let observation = request
                    .actor(addr)?
                    .observe_hold(&drain, &original, Some("43"))
                    .await;
                assert_eq!(
                    observation.is_ok(),
                    !matches!(reply, PutReply::LoseAfterApply)
                );
                if matches!(reply, PutReply::LoseAndDefer) {
                    apply_delayed(&state, StatusCode::OK)?;
                    assert!(
                        request
                            .actor(addr)?
                            .observe_hold(&drain, &original, Some("43"))
                            .await
                            .is_err()
                    );
                }
                snapshot(&state, |storage| {
                    if matches!(reply, PutReply::LoseBeforeApply) {
                        assert_eq!(storage.generation.as_deref(), Some("43"));
                    } else {
                        assert_eq!(storage.generation.as_deref(), Some("44"));
                        assert_eq!(storage.fixture.current, steady);
                    }
                    Ok(())
                })
            },
        )
        .await?;
        result?;
        assert_eq!(
            puts(&trace),
            [
                (CURRENT, Some("42")),
                (ACTIVATION, Some("0")),
                (CURRENT, Some("43"))
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn release_cas_cannot_overwrite_hold_replaced_after_verification() -> Result<()> {
    let fixture = Fixture::new()?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let original = acquire.wire().clone();
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            actor.activate(&drain, &original, "43").await?;
            reply_next(&state, PutReply::ReplaceHoldBeforeApply)?;
            assert!(actor.release(&drain, &original, "43").await.is_err());
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("600"));
                assert_eq!(to_canonical_bytes(&storage.fixture.current)?, original);
                assert_eq!(storage.ledger.as_ref().context("activation")?.1, "1");
                Ok(())
            })?;
            assert!(
                request
                    .actor(addr)?
                    .release(&drain, &original, "600")
                    .await
                    .is_err()
            );
            Ok(())
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("42")),
            (ACTIVATION, Some("0")),
            (CURRENT, Some("43"))
        ]
    );
    Ok(())
}

#[tokio::test]
async fn duplicate_delayed_ledger_cas_cannot_publish_after_release() -> Result<()> {
    let fixture = Fixture::new()?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let original = acquire.wire().clone();
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            reply_next(&state, PutReply::LoseAndDefer)?;
            assert!(actor.activate(&drain, &original, "43").await.is_err());
            assert!(actor.release(&drain, &original, "43").await.is_err());
            // The simulated provider has two copies of the same conditional write.
            // Only the first can consume the ledger predecessor.
            snapshot(&state, |storage| {
                let delivered = storage
                    .pending
                    .as_ref()
                    .context("delayed activation")?
                    .clone();
                assert_eq!(
                    storage.write(&delivered, PutReply::Acknowledge).status(),
                    StatusCode::OK
                );
                Ok(())
            })?;
            let resumed = request.actor(addr)?;
            resumed.observe_activation(&drain, &original, "43").await?;
            let release = resumed.release(&drain, &original, "43").await?;
            apply_delayed(&state, StatusCode::PRECONDITION_FAILED)?;
            request
                .actor(addr)?
                .confirm_release(&drain, &original, "43", &release)
                .await?;
            snapshot(&state, |storage| {
                assert_eq!(storage.ledger.as_ref().context("activation")?.1, "1");
                assert_eq!(storage.generation.as_deref(), Some("44"));
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("42")),
            (ACTIVATION, Some("0")),
            (CURRENT, Some("43"))
        ]
    );
    Ok(())
}

#[tokio::test]
async fn legacy_retirement_cannot_race_release_of_held_activation() -> Result<()> {
    let fixture = Fixture::new()?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let original = acquire.wire().clone();
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            actor.activate(&drain, &original, "43").await?;
            let active = actor.observe_activation(&drain, &original, "43").await?;
            let storage = arco_core::ScopedStorage::new(
                Arc::new(GcsStorageBackend::for_loopback_tests(CATALOG, addr)?),
                "tenant-a",
                "alpha",
            )?;
            let (release, retirement) = tokio::join!(
                actor.release(&drain, &original, "43"),
                retire_ledger_protocol(&storage, &active.activation_id, "synthetic", "rollback"),
            );
            assert!(matches!(
                retirement,
                Err(arco_catalog::error::CatalogError::PreconditionFailed { message })
                    if message == "ledger_protocol_held_activation_requires_coordinated_retirement"
            ));
            actor
                .confirm_release(&drain, &original, "43", &release?)
                .await?;
            snapshot(&state, |storage| {
                let (bytes, generation) = storage.ledger.as_ref().context("activation")?;
                assert_eq!(generation, "1");
                assert_eq!(
                    LedgerProtocolActivationV1::decode(bytes, &request.scope)?,
                    active
                );
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("42")),
            (ACTIVATION, Some("0")),
            (CURRENT, Some("43"))
        ]
    );
    Ok(())
}

#[tokio::test]
async fn restart_certifies_release_only_with_exact_durable_receipt() -> Result<()> {
    let fixture = Fixture::new()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture.clone()),
        PutReply::Acknowledge,
        async |addr, state| {
            let (original, receipt_bytes) = {
                let request = RequestFixture::new(&fixture)?;
                let drain = request.drain()?;
                let actor = request.actor(addr)?;
                let acquire = actor.prepare_acquisition(&drain).await?;
                let original = acquire.wire().clone();
                acquire.dispatch(&request.actor(addr)?, &drain).await?;
                actor.activate(&drain, &original, "43").await?;
                let receipt = actor.release(&drain, &original, "43").await?;
                (original, receipt.encode()?)
            };
            let restored = RequestFixture::new(&fixture)?;
            let drain = restored.drain()?;
            let actor = restored.actor(addr)?;
            let receipt = ReleaseReceipt::decode_trusted(&receipt_bytes)?;
            actor
                .confirm_release(&drain, &original, "43", &receipt)
                .await?;
            for (field, wrong) in [
                ("/provenance/activationAttemptId", json!(Uuid::new_v4())),
                ("/provenance/holdSha256", json!("a".repeat(64))),
                ("/provenance/heldRegistryGeneration", json!("42")),
                ("/resultingGeneration", json!("45")),
            ] {
                let mut corrupted: Value = serde_json::from_slice(&receipt_bytes)?;
                *corrupted.pointer_mut(field).context("receipt pointer")? = wrong;
                let wrong = ReleaseReceipt::decode_trusted(&to_canonical_bytes(&corrupted)?)?;
                assert!(
                    actor
                        .confirm_release(&drain, &original, "43", &wrong)
                        .await
                        .is_err()
                );
            }
            let rewrite = prepare_loopback_cas(
                &restored.reviewed,
                &restored.scope,
                restored.deployment,
                addr,
            )
            .await?;
            assert!(matches!(
                rewrite.compare_and_swap().await?,
                WriteResult::Success { .. }
            ));
            let error = actor
                .confirm_release(&drain, &original, "43", &receipt)
                .await
                .err()
                .context("later generation certified release")?;
            assert_eq!(
                error.to_string(),
                "exact release generation and steady bytes are unconfirmed"
            );
            snapshot(&state, |storage| {
                assert_eq!(storage.fixture.current, fixture.current);
                assert_eq!(storage.generation.as_deref(), Some("45"));
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("42")),
            (ACTIVATION, Some("0")),
            (CURRENT, Some("43")),
            (CURRENT, Some("44"))
        ]
    );
    let registry_writes: Vec<_> = trace
        .iter()
        .filter(|call| call.method == Method::PUT && call.key == CURRENT)
        .collect();
    let [_, release, rewrite] = registry_writes.as_slice() else {
        anyhow::bail!("expected hold, release and rewrite");
    };
    assert_eq!(release.body, rewrite.body);
    Ok(())
}

#[tokio::test]
async fn release_refuses_different_attempt_hold_digest_or_attestation() -> Result<()> {
    let fixture = Fixture::new()?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let wire = acquire.wire().clone();
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            actor.activate(&drain, &wire, "43").await?;
            let active = actor.observe_activation(&drain, &wire, "43").await?;
            for (field, wrong) in [
                ("/activationHold/activationAttemptId", json!(Uuid::new_v4())),
                ("/activationHold/holdSha256", json!("a".repeat(64))),
                ("/drain/statement", json!("different verified drain statement")),
                ("/state", json!({
                    "kind": "retired", "retiredBy": "synthetic", "reason": "rollback", "retiredAtMs": 101,
                })),
            ] {
                let mut crossed = serde_json::to_value(&active)?;
                *crossed.pointer_mut(field).context("activation fixture field")? = wrong;
                let bytes = Bytes::from(to_canonical_bytes(&crossed)?);
                // Each crossed record remains a valid v3 record for this exact scope.
                LedgerProtocolActivationV1::decode(&bytes, &request.scope)?;
                snapshot(&state, |storage| {
                    storage.ledger = Some((bytes.clone(), "9".into()));
                    Ok(())
                })?;
                let error = actor.release(&drain, &wire, "43").await.err().context("release accepted crossed activation")?;
                assert_eq!(error.to_string(), "ledger activation does not prove this exact hold", "{field}");
                snapshot(&state, |storage| {
                    assert_eq!(storage.generation.as_deref(), Some("43"));
                    assert_eq!(to_canonical_bytes(&storage.fixture.current)?, wire);
                    let (stored, version) = storage.ledger.as_ref().context("stored crossed activation")?;
                    assert_eq!(stored, &bytes);
                    assert_eq!(version, "9");
                    Ok(())
                })?;
            }
            Ok(())
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [(CURRENT, Some("42")), (ACTIVATION, Some("0"))]
    );
    Ok(())
}

#[tokio::test]
async fn delayed_release_cas_cannot_overwrite_replacement_hold() -> Result<()> {
    let fixture = Fixture::new()?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let replacement_attempt = Uuid::new_v4();
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let wire = acquire.wire().clone();
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            actor.activate(&drain, &wire, "43").await?;
            reply_next(&state, PutReply::LoseAndDefer)?;
            assert!(actor.release(&drain, &wire, "43").await.is_err());

            let mut replacement: Value = serde_json::from_slice(&wire)?;
            replacement["hold"]["activationAttemptId"] = json!(replacement_attempt);
            snapshot(&state, |storage| {
                storage.generation = Some("44".into());
                storage.fixture.current = replacement.clone();
                Ok(())
            })?;
            apply_delayed(&state, StatusCode::PRECONDITION_FAILED)?;
            assert!(actor.release(&drain, &wire, "43").await.is_err());
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("44"));
                assert_eq!(storage.fixture.current, replacement);
                assert_eq!(storage.ledger.as_ref().context("activation")?.1, "1");
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("42")),
            (ACTIVATION, Some("0")),
            (CURRENT, Some("43"))
        ]
    );
    Ok(())
}
