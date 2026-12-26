use arco_catalog::metastore::ledger::protocol::{
    LedgerActivationHold, LedgerLegacyBoundary, MAX_ACTIVATION_BYTES,
};

use super::*;

async fn assert_preflight_refuses(
    request: &RequestFixture,
    ledger: Option<Bytes>,
    reason: &str,
) -> Result<()> {
    let fixture = Fixture::new()?;
    let steady = to_canonical_bytes(&fixture.current)?;
    let mut storage = registry(fixture);
    let predecessor = ledger.map(|bytes| (bytes, "8".into()));
    storage.ledger.clone_from(&predecessor);
    let (result, trace) =
        trace_registry_controlled(storage, PutReply::Acknowledge, async |addr, state| {
            let actor = request.actor(addr)?;
            let error = actor
                .prepare_acquisition(&request.drain()?)
                .await
                .err()
                .context("preflight prepared an ineligible hold")?;
            assert!(format!("{error:#}").contains(reason), "{error:#}");
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("42"));
                assert_eq!(to_canonical_bytes(&storage.fixture.current)?, steady);
                assert_eq!(storage.ledger, predecessor);
                Ok(())
            })
        })
        .await?;
    result?;
    assert!(puts(&trace).is_empty());
    assert!(trace.iter().any(|call| {
        call.method == Method::GET && call.bucket == CATALOG && call.key == ACTIVATION
    }));
    Ok(())
}

#[tokio::test]
async fn acquisition_preflight_refuses_all_active_wire_versions_without_writing() -> Result<()> {
    let request = RequestFixture::new(&Fixture::new()?)?;
    let drain = request.drain()?;
    let v1 = LedgerProtocolActivationV1::first(&request.scope, drain.attestation.clone())?;
    let mut v2 = v1.clone();
    v2.version = 2;
    v2.legacy_boundary = Some(LedgerLegacyBoundary::Empty);
    let v3 = LedgerProtocolActivationV1::for_hold(
        &request.scope,
        None,
        drain.attestation.clone(),
        LedgerActivationHold {
            activation_attempt_id: drain.attempt,
            hold_sha256: "a".repeat(64),
            held_registry_generation: "8".into(),
        },
    )?;
    for active in [v1, v2, v3] {
        assert_preflight_refuses(
            &request,
            Some(active.encode()?),
            "ledger_protocol_already_active",
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn acquisition_preflight_refuses_ineligible_retired_predecessors_without_writing()
-> Result<()> {
    let request = RequestFixture::new(&Fixture::new()?)?;
    let mut retired =
        LedgerProtocolActivationV1::first(&request.scope, request.ledger_drain.clone())?;
    retired.state = LedgerProtocolState::Retired {
        retired_by: "synthetic".into(),
        reason: "rollback".into(),
        retired_at_ms: 99,
    };
    assert_preflight_refuses(
        &request,
        Some(retired.encode()?),
        "names the retired deployment",
    )
    .await?;
    retired.deployment_id = "earlier deployment".into();
    retired
        .drain
        .deployment_id
        .clone_from(&retired.deployment_id);
    let LedgerProtocolState::Retired { retired_at_ms, .. } = &mut retired.state else {
        anyhow::bail!("expected retired predecessor");
    };
    *retired_at_ms = request.ledger_drain.attested_at_ms;
    assert_preflight_refuses(&request, Some(retired.encode()?), "predates the rollback").await?;
    let LedgerProtocolState::Retired { retired_at_ms, .. } = &mut retired.state else {
        anyhow::bail!("expected retired predecessor");
    };
    *retired_at_ms -= 1;
    retired.generation = u64::MAX;
    retired.supersedes = Some(retired.activation_id.clone());
    assert_preflight_refuses(&request, Some(retired.encode()?), "generation exhausted").await
}

#[tokio::test]
async fn acquisition_preflight_reserves_eventual_generation_and_timestamp_width() -> Result<()> {
    let fixture = Fixture::new()?;
    let mut request = RequestFixture::new(&fixture)?;
    request.ledger_drain.statement = "escaped \"quote\" and newline\n".into();
    let mut widest = LedgerProtocolActivationV1::for_hold(
        &request.scope,
        None,
        request.ledger_drain.clone(),
        LedgerActivationHold {
            activation_attempt_id: request.drain()?.attempt,
            hold_sha256: "a".repeat(64),
            held_registry_generation: "9223372036854775807".into(),
        },
    )?;
    widest.activated_at_ms = i64::MIN;
    let remaining = MAX_ACTIVATION_BYTES
        .checked_sub(widest.encode()?.len())
        .context("fixture size")?;
    request
        .ledger_drain
        .statement
        .push_str(&"x".repeat(remaining));
    let mut storage = registry(fixture);
    storage.generation = Some("9223372036854775806".into());
    let (result, trace) =
        trace_registry_controlled(storage, PutReply::Acknowledge, async |addr, state| {
            let drain = request.drain()?;
            let actor = request.actor(addr)?;
            let acquire = actor.prepare_acquisition(&drain).await?;
            let wire = acquire.wire().clone();
            let generation = "9223372036854775807";
            acquire.dispatch(&request.actor(addr)?, &drain).await?;
            assert_eq!(
                actor.observe_hold(&drain, &wire, Some(generation)).await?,
                generation
            );
            assert!(matches!(
                actor.activate(&drain, &wire, generation).await?,
                WriteResult::Success { .. }
            ));
            snapshot(&state, |storage| {
                let (bytes, version) = storage.ledger.as_ref().context("stored activation")?;
                assert!(bytes.len() <= MAX_ACTIVATION_BYTES);
                assert_eq!(version, "1");
                Ok(())
            })
        })
        .await?;
    result?;
    assert_eq!(
        puts(&trace),
        [
            (CURRENT, Some("9223372036854775806")),
            (ACTIVATION, Some("0"))
        ]
    );
    request.ledger_drain.statement.push('x');
    assert_preflight_refuses(&request, None, "ledger activation is oversized").await
}

#[tokio::test]
async fn dispatch_refuses_legacy_activation_after_prepare_without_writing_registry() -> Result<()> {
    use arco_catalog::metastore::ledger::protocol::activate_ledger_protocol;

    let fixture = Fixture::new()?;
    let steady = to_canonical_bytes(&fixture.current)?;
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let acquire = request.actor(addr)?.prepare_acquisition(&drain).await?;
            let storage = arco_core::ScopedStorage::new(
                Arc::new(GcsStorageBackend::for_loopback_tests(CATALOG, addr)?),
                "tenant-a",
                "alpha",
            )?;
            let active = activate_ledger_protocol(&storage, request.ledger_drain.clone()).await?;
            let error = acquire
                .dispatch(&request.actor(addr)?, &drain)
                .await
                .err()
                .context("dispatch accepted an already active ledger")?;
            assert!(error.to_string().contains("ledger_protocol_already_active"));
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("42"));
                assert_eq!(to_canonical_bytes(&storage.fixture.current)?, steady);
                assert_eq!(
                    storage.ledger.as_ref(),
                    Some(&(active.encode()?, "1".into()))
                );
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert_eq!(puts(&trace), [(ACTIVATION, Some("0"))]);
    Ok(())
}

#[tokio::test]
async fn dispatch_rejects_changed_drain_binding_and_base_generation() -> Result<()> {
    let fixture = Fixture::new()?;
    let steady = fixture.current.clone();
    let request = RequestFixture::new(&fixture)?;
    let drain = request.drain()?;
    let different_attestation = LedgerDrainAttestation {
        statement: "different statement".into(),
        ..request.ledger_drain.clone()
    };
    let (result, trace) = trace_registry_controlled(
        registry(fixture),
        PutReply::Acknowledge,
        async |addr, state| {
            let actor = request.actor(addr)?;
            for changed in [
                VerifiedDrain {
                    attempt: Uuid::new_v4(),
                    ..request.drain()?
                },
                VerifiedDrain {
                    artifact: b"changed artifact",
                    ..request.drain()?
                },
                VerifiedDrain {
                    attestation: &different_attestation,
                    ..request.drain()?
                },
            ] {
                let acquire = actor.prepare_acquisition(&drain).await?;
                assert!(acquire.dispatch(&actor, &changed).await.is_err());
            }
            let acquire = actor.prepare_acquisition(&drain).await?;
            snapshot(&state, |storage| {
                storage.generation = Some("43".into());
                Ok(())
            })?;
            assert!(acquire.dispatch(&actor, &drain).await.is_err());
            snapshot(&state, |storage| {
                assert_eq!(storage.generation.as_deref(), Some("43"));
                assert_eq!(storage.fixture.current, steady);
                assert!(storage.ledger.is_none());
                Ok(())
            })
        },
    )
    .await?;
    result?;
    assert!(puts(&trace).is_empty());
    Ok(())
}
