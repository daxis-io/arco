//! Synthetic observations of the real ADR-045 activation API in `SlotBackend`.
//! The hold key and attempt labels exist only in this fixture. The coordinator
//! reports evidence and has no release path. The separate stale-release test
//! exercises only an in-memory compare-and-swap on the mock registry key.

use super::*;
use arco_catalog::metastore::ledger::protocol::{
    LedgerActivationHold, activate_ledger_protocol, load_ledger_protocol, retire_ledger_protocol,
};

const ACTIVATION: &str = LEDGER_PROTOCOL_ACTIVATION_PATH;
const HOLD: &str = "fixture/registry-hold";
const ATTEMPT: &str = "synthetic attempt A";
const REPLACEMENT: &str = "synthetic attempt B";

fn proposed_drain() -> LedgerDrainAttestation {
    // An opaque fixture label, with no production statement encoding.
    LedgerDrainAttestation {
        statement: ATTEMPT.into(),
        ..drain("release-1/current")
    }
}

async fn put_hold(
    storage: &ScopedStorage,
    label: &'static str,
    condition: WritePrecondition,
) -> (Bytes, String) {
    let bytes = Bytes::from_static(label.as_bytes());
    let WriteResult::Success { version } = storage
        .put_raw(HOLD, bytes.clone(), condition)
        .await
        .expect("write mock hold")
    else {
        panic!("mock hold write precondition failed");
    };
    (bytes, version)
}

// All reads of bytes and versions below occur with the writer gated or settled.
async fn snapshot(storage: &ScopedStorage, key: &str) -> Option<(Bytes, String)> {
    let meta = storage.head_raw(key).await.expect("object metadata")?;
    let bytes = storage.get_raw(key).await.expect("read object");
    Some((bytes, meta.version))
}

#[derive(Debug, PartialEq, Eq)]
enum Observation {
    RetainHold,
    MatchingActivation(Box<LedgerProtocolActivationV1>),
}

async fn observe(
    storage: &ScopedStorage,
    drain: &LedgerDrainAttestation,
    generation: u64,
    supersedes: Option<&str>,
) -> Observation {
    // The real loader validates the exact scope and record format.
    match load_ledger_protocol(storage).await.expect("fresh readback") {
        Some(record)
            if record.is_active()
                && &record.drain == drain
                && record.generation == generation
                && record.supersedes.as_deref() == supersedes =>
        {
            Observation::MatchingActivation(Box::new(record))
        }
        _ => Observation::RetainHold,
    }
}

async fn assert_persisted(
    storage: &ScopedStorage,
    record: &LedgerProtocolActivationV1,
) -> (Bytes, String) {
    let (bytes, version) = snapshot(storage, ACTIVATION)
        .await
        .expect("stored activation");
    assert_eq!(
        bytes.as_ref(),
        serde_json::to_vec_pretty(record).expect("activation bytes")
    );
    (bytes, version)
}

fn fresh_storage(f: &Fixture) -> ScopedStorage {
    ScopedStorage::new(f.backend.clone(), TENANT, WORKSPACE).expect("second storage handle")
}

async fn delayed_activation(f: &Fixture, retired: Option<&LedgerProtocolActivationV1>) {
    let mut drain = proposed_drain();
    let (generation, supersedes) = if let Some(record) = retired {
        let LedgerProtocolState::Retired { retired_at_ms, .. } = &record.state else {
            panic!("expected the prior retired record");
        };
        drain.attested_at_ms = *retired_at_ms + 1;
        (record.generation + 1, Some(record.activation_id.as_str()))
    } else {
        (1, None)
    };

    let hold = put_hold(&f.storage, ATTEMPT, WritePrecondition::DoesNotExist).await;
    let before = snapshot(&f.storage, ACTIVATION).await;
    let writes_before = f.backend.creates_of(ACTIVATION);
    let mut gate = f.backend.pause_put(ACTIVATION);
    let writer = fresh_storage(f);
    let proposed = drain.clone();
    let pending = tokio::spawn(async move { activate_ledger_protocol(&writer, proposed).await });
    tokio::time::timeout(Duration::from_secs(10), gate.arrived())
        .await
        .expect("activation reached the PUT gate");
    assert!(!pending.is_finished());

    let reader = fresh_storage(f);
    assert_eq!(
        load_ledger_protocol(&reader)
            .await
            .expect("pre-write read")
            .as_ref(),
        retired
    );
    assert_eq!(snapshot(&reader, ACTIVATION).await, before);
    assert_eq!(
        observe(&reader, &drain, generation, supersedes).await,
        Observation::RetainHold
    );
    assert_eq!(snapshot(&reader, HOLD).await.as_ref(), Some(&hold));
    assert_eq!(f.backend.creates_of(ACTIVATION), writes_before);

    gate.release();
    let settled = pending
        .await
        .expect("writer task")
        .expect("activation lands");
    let persisted = assert_persisted(&reader, &settled).await;
    if let Some((_, old_version)) = before {
        assert_ne!(persisted.1, old_version);
    }
    assert_eq!(
        observe(&reader, &drain, generation, supersedes).await,
        Observation::MatchingActivation(Box::new(settled.clone()))
    );
    assert_eq!(f.backend.creates_of(ACTIVATION), writes_before + 1);

    let mutations_before_retry = f.backend.creates.lock().expect("write log").len();
    let retry = activate_ledger_protocol(&reader, drain)
        .await
        .expect("same proposed tuple");
    assert_eq!(retry, settled);
    assert_eq!(snapshot(&reader, ACTIVATION).await, Some(persisted));
    assert_eq!(snapshot(&reader, HOLD).await.as_ref(), Some(&hold));
    assert_eq!(
        f.backend.creates.lock().expect("write log").len(),
        mutations_before_retry
    );
    assert!(f.backend.deletes.lock().expect("delete log").is_empty());
}

#[tokio::test]
async fn missing_read_during_delayed_activation_keeps_hold() {
    delayed_activation(&fixture(), None).await;
}

#[tokio::test]
async fn retired_read_during_delayed_reactivation_keeps_hold() {
    let f = fixture();
    let prior = activate_ledger_protocol(&f.storage, drain("release-1/prior"))
        .await
        .expect("prior activation");
    let retired = retire_ledger_protocol(
        &f.storage,
        &prior.activation_id,
        "operator",
        "fixture rollback",
    )
    .await
    .expect("prior retirement");
    assert_persisted(&f.storage, &retired).await;
    delayed_activation(&f, Some(&retired)).await;
}

async fn uncertain_write(fault: Fault, persisted: bool) {
    let f = fixture();
    let drain = proposed_drain();
    let hold = put_hold(&f.storage, ATTEMPT, WritePrecondition::DoesNotExist).await;
    f.backend.inject(fault, ACTIVATION);
    let error = activate_ledger_protocol(&f.storage, drain.clone())
        .await
        .expect_err("activation acknowledgement failed");
    assert!(matches!(
        error,
        CatalogError::Storage { message }
            if message.starts_with("injected storage fault: ") && message.ends_with(ACTIVATION)
    ));
    assert!(f.backend.unconsumed_fault_suffixes().is_empty());

    let reader = fresh_storage(&f);
    let before_retry = match observe(&reader, &drain, 1, None).await {
        Observation::MatchingActivation(record) => {
            assert!(persisted);
            assert_eq!(f.backend.creates_of(ACTIVATION), 1);
            Some(assert_persisted(&reader, &record).await)
        }
        Observation::RetainHold => {
            assert!(!persisted);
            assert_eq!(snapshot(&reader, ACTIVATION).await, None);
            assert_eq!(f.backend.creates_of(ACTIVATION), 0);
            None
        }
    };
    assert_eq!(snapshot(&reader, HOLD).await.as_ref(), Some(&hold));

    // An explicit same-tuple retry also covers the failed-before-write case.
    let retry = activate_ledger_protocol(&reader, drain.clone())
        .await
        .expect("retry");
    assert_eq!(
        observe(&reader, &drain, 1, None).await,
        Observation::MatchingActivation(Box::new(retry.clone()))
    );
    let after_retry = assert_persisted(&reader, &retry).await;
    if let Some(before_retry) = before_retry {
        assert_eq!(after_retry, before_retry);
    }
    assert_eq!(f.backend.creates_of(ACTIVATION), 1);
    assert_eq!(snapshot(&reader, HOLD).await.as_ref(), Some(&hold));
}

#[tokio::test]
async fn lost_ack_after_persistence_recovers_exact_activation() {
    uncertain_write(Fault::LandThenFailPut, true).await;
}

#[tokio::test]
async fn failed_ack_without_persistence_keeps_hold() {
    uncertain_write(Fault::FailPut, false).await;
}

#[tokio::test]
async fn existing_activation_for_same_deployment_does_not_prove_new_hold() {
    let f = fixture();
    let proposed = proposed_drain();
    let prior_drain = drain(&proposed.deployment_id);
    let prior = activate_ledger_protocol(&f.storage, prior_drain.clone())
        .await
        .expect("earlier activation with the legacy drain claims");
    let stored = assert_persisted(&f.storage, &prior).await;
    let hold = put_hold(&f.storage, ATTEMPT, WritePrecondition::DoesNotExist).await;
    let reader = fresh_storage(&f);

    assert_eq!(prior.deployment_id, proposed.deployment_id);
    assert_ne!(prior.drain.statement, proposed.statement);
    assert_eq!(
        activate_ledger_protocol(&reader, prior_drain)
            .await
            .expect("documented same-drain retry"),
        prior
    );
    assert!(matches!(
        activate_ledger_protocol(&reader, proposed.clone()).await,
        Err(CatalogError::PreconditionFailed { message }) if message == "ledger_protocol_already_active"
    ));
    assert_eq!(
        observe(&reader, &proposed, 1, None).await,
        Observation::RetainHold
    );
    assert_eq!(snapshot(&reader, HOLD).await.as_ref(), Some(&hold));
    assert_eq!(snapshot(&reader, ACTIVATION).await, Some(stored));
    assert_eq!(f.backend.creates_of(ACTIVATION), 1);
}

#[tokio::test]
async fn stale_conditional_release_preserves_replacement_hold() {
    let f = fixture();
    let (_, stale_version) = put_hold(&f.storage, ATTEMPT, WritePrecondition::DoesNotExist).await;
    let replacement = fresh_storage(&f);
    let expected = put_hold(
        &replacement,
        REPLACEMENT,
        WritePrecondition::MatchesVersion(stale_version.clone()),
    )
    .await;
    assert_eq!(snapshot(&replacement, HOLD).await.as_ref(), Some(&expected));
    assert_ne!(stale_version, expected.1);

    assert!(matches!(
        f.storage
            .put_raw(HOLD, Bytes::from_static(b"released"), WritePrecondition::MatchesVersion(stale_version))
            .await
            .expect("stale release CAS returns a result"),
        WriteResult::PreconditionFailed { current_version } if current_version == expected.1.as_str()
    ));
    assert_eq!(snapshot(&replacement, HOLD).await, Some(expected));
    assert_eq!(f.backend.creates_of(HOLD), 2);
    assert!(f.backend.deletes.lock().expect("delete log").is_empty());
}

async fn store_held_activation(
    storage: &ScopedStorage,
    drain: LedgerDrainAttestation,
) -> (Bytes, String) {
    let held = LedgerProtocolActivationV1::for_hold(
        storage.scope(),
        None,
        drain,
        LedgerActivationHold {
            activation_attempt_id: uuid::Uuid::new_v4(),
            hold_sha256: "a".repeat(64),
            held_registry_generation: "43".into(),
        },
    )
    .expect("held activation");
    let bytes = held.encode().expect("held activation bytes");
    let WriteResult::Success { version } = storage
        .put_raw(ACTIVATION, bytes.clone(), WritePrecondition::DoesNotExist)
        .await
        .expect("write held activation")
    else {
        panic!("held activation lost the CAS");
    };
    (bytes, version)
}

#[tokio::test]
async fn legacy_same_drain_refuses_existing_held_activation() {
    let f = fixture();
    let drain = proposed_drain();
    let held = store_held_activation(&f.storage, drain.clone()).await;
    let observed = activate_ledger_protocol(&fresh_storage(&f), drain).await;
    assert!(matches!(
        observed,
        Err(CatalogError::PreconditionFailed { message }) if message == "ledger_protocol_already_active"
    ));
    assert_eq!(snapshot(&f.storage, ACTIVATION).await, Some(held));
    assert_eq!(f.backend.creates_of(ACTIVATION), 1);
}

#[tokio::test]
async fn legacy_same_drain_refuses_held_activation_after_losing_cas() {
    let f = fixture();
    let drain = proposed_drain();
    let mut gate = f.backend.pause_put(ACTIVATION);
    let legacy = fresh_storage(&f);
    let proposed = drain.clone();
    let pending = tokio::spawn(async move { activate_ledger_protocol(&legacy, proposed).await });
    tokio::time::timeout(Duration::from_secs(10), gate.arrived())
        .await
        .expect("legacy writer reached its create");
    let held = store_held_activation(&f.storage, drain).await;
    gate.release();
    let observed = pending.await.expect("legacy writer task");
    assert!(matches!(
        observed,
        Err(CatalogError::PreconditionFailed { message })
            if message == "ledger protocol activation changed concurrently"
    ));
    assert_eq!(snapshot(&f.storage, ACTIVATION).await, Some(held));
    assert_eq!(f.backend.creates_of(ACTIVATION), 1);
}
