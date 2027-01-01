//! Identity fence, convergence and durable cuts of accepted-wake delivery.

use super::pointer_takeover::{current, lock};
use super::*;
use crate::orchestration::fold_capabilities::WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1 as CAPABILITY;
use crate::orchestration_manifest_pointer_path;

fn backend() -> Arc<FaultBackend> {
    Arc::new(FaultBackend::new(Arc::new(MemoryBackend::new())).with_bound_pointer_reads())
}

fn open(backend: &Arc<FaultBackend>) -> WorkerPull {
    WorkerPull::new(backend.scope(), config())
        .unwrap()
        .with_durable_wake_draft()
}

fn ready(backend: &Arc<FaultBackend>) -> WorkerPull {
    open(backend).with_wake_delivery_ready()
}

async fn logical(host: &WorkerPull) -> Vec<u8> {
    current(&host.storage).await.0.logical_bytes.to_vec()
}

async fn selected(host: &WorkerPull) -> (PullState, FoldState) {
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    (manifest.worker_pull.unwrap(), fold)
}

fn attempts(fold: &FoldState, run: &str) -> Vec<u32> {
    fold.dispatch_outbox
        .values()
        .filter(|row| row.run_id == run)
        .map(|row| row.attempt)
        .collect()
}

/// Copies of `a` that each differ from the selected wake in one part of its identity.
fn stale_deliveries(a: &AcceptedWake, b: &AcceptedWake) -> [AcceptedWake; 7] {
    [
        AcceptedWake {
            tenant: "other".into(),
            ..a.clone()
        },
        AcceptedWake {
            workspace: "other".into(),
            ..a.clone()
        },
        AcceptedWake {
            run_id: b.run_id.clone(),
            ..a.clone()
        },
        AcceptedWake {
            plan_id: b.plan_id.clone(),
            ..a.clone()
        },
        AcceptedWake {
            delivery_id: b.delivery_id.clone(),
            ..a.clone()
        },
        AcceptedWake {
            generation: 2,
            delivery_id: "wake:a:2".into(),
            ..a.clone()
        },
        AcceptedWake {
            acceptance_revision: b.acceptance_revision.clone(),
            ..a.clone()
        },
    ]
}

#[tokio::test]
async fn wake_delivery_is_fenced_to_one_acceptance_and_replays_its_record() {
    let backend = backend();
    let host = ready(&backend);
    host.activate_wake_delivery().await.unwrap();
    assert!(host.pending_wakes().await.unwrap().is_empty());
    // More roots than one advance dispatches, so the delivery must cover the whole run.
    host.accept_plan(&plan("a", MAX_ADVANCE_ITEMS + 1))
        .await
        .unwrap();
    host.accept_plan(&plan("b", 1)).await.unwrap();
    let before = logical(&host).await;
    let pending = host.pending_wakes().await.unwrap();
    assert_eq!(logical(&host).await, before);
    let [a, b] = pending.as_slice() else {
        panic!("expected two pending wakes, got {pending:?}");
    };
    assert_eq!((a.delivery_id.as_str(), a.generation), ("wake:a:1", 1));
    assert_ne!(a.acceptance_revision, b.acceptance_revision);

    for stale in stale_deliveries(a, b) {
        assert!(matches!(
            host.deliver_wake(&stale).await,
            Err(PullError::Conflict(
                "wake delivery does not match the selected acceptance"
            ))
        ));
    }
    let unknown = AcceptedWake {
        run_id: "unknown".into(),
        ..a.clone()
    };
    assert!(matches!(
        host.deliver_wake(&unknown).await,
        Err(PullError::RunNotFound)
    ));
    assert_eq!(logical(&host).await, before);

    let delivered = host.deliver_wake(a).await.unwrap();
    assert_eq!(&delivered.wake, a);
    assert_eq!(delivered.dispatched.len(), MAX_ADVANCE_ITEMS + 1);
    let (state, fold) = selected(&host).await;
    assert_eq!(attempts(&fold, "a"), [1; MAX_ADVANCE_ITEMS + 1]);
    assert!(attempts(&fold, "b").is_empty());
    let wake = state.accepted_runs["a"].wake.as_ref().unwrap();
    assert!(!wake.pending);
    assert_eq!(
        wake.acknowledgement,
        Some(WakeAcknowledgement {
            generation: 1,
            acceptance_revision: a.acceptance_revision.clone(),
            dispatched: delivered.dispatched.clone(),
            acknowledged_at: delivered.acknowledged_at,
        })
    );
    assert_eq!(host.pending_wakes().await.unwrap(), std::slice::from_ref(b));

    let after = logical(&host).await;
    drop(host);
    let host = ready(&backend);
    assert_eq!(host.deliver_wake(a).await.unwrap(), delivered);
    assert_eq!(logical(&host).await, after);

    // An earlier advance leaves nothing to dispatch. The delivery only records that.
    host.advance().await.unwrap();
    let late = host.deliver_wake(b).await.unwrap();
    assert!(late.dispatched.is_empty());
    let (_, fold) = selected(&host).await;
    assert_eq!(attempts(&fold, "a"), [1; MAX_ADVANCE_ITEMS + 1]);
    assert_eq!(attempts(&fold, "b"), [1]);
    assert!(host.pending_wakes().await.unwrap().is_empty());
}

#[tokio::test]
async fn wake_delivery_recovers_from_each_cut_around_its_publication() {
    // The first cut leaves an unselected candidate. The second selects it without a reply.
    for (fault, applied) in [
        (Fault::ArmPausePublication, false),
        (Fault::ArmPausePublicationAck, true),
    ] {
        let backend = backend();
        let host = ready(&backend);
        host.accept_plan(&plan("run", 1)).await.unwrap();
        host.activate_wake_delivery().await.unwrap();
        let [wake] = <[_; 1]>::try_from(host.pending_wakes().await.unwrap()).unwrap();
        let before = logical(&host).await;

        backend.arm(fault);
        {
            let mut delivery = Box::pin(host.deliver_wake(&wake));
            tokio::select! {
                () = backend.arrived.notified() => {}
                result = &mut delivery => panic!("delivery passed its cut: {result:?}"),
            }
        }
        drop(host);
        assert_eq!(backend.armed.load(Ordering::SeqCst), Fault::None as u8);
        let host = ready(&backend);
        lock(&host.storage).force_break().await.unwrap();

        let cut = logical(&host).await;
        assert_eq!(cut != before, applied);
        // Dispatch and acknowledgement are either both selected or both absent.
        let (state, fold) = selected(&host).await;
        let recorded = state.accepted_runs["run"]
            .wake
            .as_ref()
            .unwrap()
            .acknowledgement
            .clone();
        assert_eq!(recorded.is_some(), applied);
        assert_eq!(attempts(&fold, "run").len(), usize::from(applied));
        let pending = host.pending_wakes().await.unwrap();
        assert_eq!(pending.contains(&wake), !applied);

        let delivered = host.deliver_wake(&wake).await.unwrap();
        if let Some(recorded) = recorded {
            assert_eq!(delivered.dispatched, recorded.dispatched);
            assert_eq!(delivered.acknowledged_at, recorded.acknowledged_at);
            assert_eq!(logical(&host).await, cut);
        }
        assert_eq!(delivered.dispatched.len(), 1);
        assert_eq!(attempts(&selected(&host).await.1, "run"), [1]);
        assert_eq!(host.deliver_wake(&wake).await.unwrap(), delivered);
    }
}

#[tokio::test]
async fn wake_acknowledgement_must_match_its_entry_and_pending_bytes_are_unchanged() {
    let host = ready(&backend());
    host.accept_plan(&plan("run", 1)).await.unwrap();
    host.activate_wake_delivery().await.unwrap();
    let (state, _) = selected(&host).await;
    let pending = state.accepted_runs["run"].wake.clone().unwrap();
    assert!(pending.acknowledgement_matches());
    let bytes = serde_json::to_value(&pending).unwrap();
    assert!(bytes.get("acknowledgement").is_none());
    assert_eq!(
        serde_json::from_value::<ImmediateWake>(bytes).unwrap(),
        pending
    );

    let [wake] = <[_; 1]>::try_from(host.pending_wakes().await.unwrap()).unwrap();
    host.deliver_wake(&wake).await.unwrap();
    let (state, _) = selected(&host).await;
    let settled = state.accepted_runs["run"].wake.clone().unwrap();
    assert!(settled.acknowledgement_matches());
    let mut still_pending = settled.clone();
    still_pending.pending = true;
    let mut unrecorded = settled.clone();
    unrecorded.acknowledgement = None;
    let mut other_generation = settled.clone();
    other_generation
        .acknowledgement
        .as_mut()
        .unwrap()
        .generation = 2;
    let mut other_acceptance = settled;
    other_acceptance
        .acknowledgement
        .as_mut()
        .unwrap()
        .acceptance_revision = "other".into();
    for corrupt in [
        still_pending,
        unrecorded,
        other_generation,
        other_acceptance,
    ] {
        assert!(!corrupt.acknowledgement_matches(), "{corrupt:?}");
    }
}

#[tokio::test]
async fn wake_routes_need_the_draft_and_the_control_credential() {
    let get = |router: Router, token: String| async move {
        let request = Request::get("/wakes")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        router.oneshot(request).await.unwrap()
    };
    let control = config().control_token.expose_str().to_owned();
    let session = config().sessions["left"].expose_str().to_owned();

    let ordinary = WorkerPull::new(storage(), config()).unwrap();
    assert_eq!(
        get(ordinary.router(), control.clone()).await.status(),
        StatusCode::NOT_FOUND
    );

    let host = ready(&backend());
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let activate = "/wakes/activate";
    let (status, _) = post(&host.router(), activate, &session, &Value::Null).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, body) = post(&host.router(), activate, &control, &Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["capability"], CAPABILITY);
    for router in [host.router(), host.execution_router()] {
        assert_eq!(
            get(router, session.clone()).await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let response = get(host.router(), control.clone()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let [wake] = serde_json::from_slice::<[Value; 1]>(&body).unwrap();

    let before = logical(&host).await;
    let route = "/wakes/deliver";
    let (status, _) = post(&host.router(), route, &session, &wake).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let mut stale = wake.clone();
    stale["generation"] = serde_json::json!(2);
    let (status, _) = post(&host.router(), route, &control, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(logical(&host).await, before);
    let (status, first) = post(&host.router(), route, &control, &wake).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["wake"], wake);
    let (status, replay) = post(&host.execution_router(), route, &control, &wake).await;
    assert_eq!((status, replay), (StatusCode::OK, first));
}

/// The wake entry and capability list of builds from #762 through `66836074`. Do not update
/// these copies.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)] // Only the decoding result matters.
struct WakeBeforeDelivery {
    generation: u64,
    delivery_id: String,
    acceptance_event_id: String,
    #[serde(default)]
    acceptance_revision: Option<String>,
    #[serde(default)]
    binding_mac: Option<String>,
    pending: bool,
}

const CAPABILITIES_BEFORE_DELIVERY: [&str; 4] = [
    "dependency_release.verified_output.v1",
    "lease_expiry.v1",
    "partition_status.materialization_order.v1",
    "worker_pull.immediate_wake.v1",
];

#[tokio::test]
async fn earlier_draft_builds_are_refused_at_activation_before_any_acknowledgement() {
    let backend = backend();
    let host = open(&backend);
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let unsupported = |manifest: &OrchestrationManifest| -> Vec<String> {
        manifest
            .fold_capabilities
            .iter()
            .filter(|name| !CAPABILITIES_BEFORE_DELIVERY.contains(&name.as_str()))
            .cloned()
            .collect()
    };
    let decode = |manifest: &OrchestrationManifest| {
        let state = manifest.worker_pull.as_ref().unwrap();
        let wake = serde_json::to_value(state.accepted_runs["run"].wake.as_ref().unwrap());
        serde_json::from_value::<WakeBeforeDelivery>(wake.unwrap())
    };
    let (pending, _) = host.compactor.load_state().await.unwrap();
    assert!(unsupported(&pending).is_empty());
    assert!(decode(&pending).unwrap().pending);

    // Activation is the boundary: the entry still decodes, and only the capability refuses.
    let host = ready(&backend);
    host.activate_wake_delivery().await.unwrap();
    let (active, _) = host.compactor.load_state().await.unwrap();
    assert!(decode(&active).unwrap().pending);
    assert_eq!(unsupported(&active), [CAPABILITY]);
    // The validation that such a build runs, with a name that this build lacks.
    let mut unknown = active.clone();
    unknown.fold_capabilities.remove(CAPABILITY);
    unknown
        .fold_capabilities
        .insert("worker_pull.unknown.v1".into());
    let refusal = unknown.validate_delete_channel().unwrap_err();
    assert!(
        refusal.contains("unsupported fold capability 'worker_pull.unknown.v1'"),
        "{refusal}"
    );

    let [wake] = <[_; 1]>::try_from(host.pending_wakes().await.unwrap()).unwrap();
    host.deliver_wake(&wake).await.unwrap();
    let (mut acknowledged, _) = host.compactor.load_state().await.unwrap();
    let error = decode(&acknowledged).unwrap_err().to_string();
    assert!(error.contains("unknown field `acknowledgement`"), "{error}");

    // An acknowledgement without its capability is invalid evidence for this build too.
    let state = acknowledged.worker_pull.clone().unwrap();
    state
        .require_acknowledgement_capability(&acknowledged)
        .unwrap();
    acknowledged.fold_capabilities.remove(CAPABILITY);
    assert!(matches!(
        state.require_acknowledgement_capability(&acknowledged),
        Err(PullError::Conflict(_))
    ));
}

#[tokio::test]
async fn pending_wake_becomes_deliverable_only_after_readiness_and_activation() {
    let backend = backend();
    let gated = open(&backend);
    gated.accept_plan(&plan("run", 1)).await.unwrap();
    let pending = gated.pending_wakes().await.unwrap();
    let wake = &pending[0];
    let accepted = current(&gated.storage).await.1;
    assert!(matches!(
        gated.deliver_wake(wake).await,
        Err(PullError::Conflict(
            "wake delivery is not ready on this host"
        ))
    ));
    assert!(matches!(
        gated.activate_wake_delivery().await,
        Err(PullError::Conflict(
            "wake delivery is not ready on this host"
        ))
    ));
    let host = ready(&backend);
    assert!(matches!(
        host.deliver_wake(wake).await,
        Err(PullError::Conflict(
            "wake acknowledgement capability is not active"
        ))
    ));
    assert_eq!(host.pending_wakes().await.unwrap(), pending);
    // Not even a pointer claim was written.
    assert_eq!(current(&host.storage).await.1, accepted);

    // The compactor also refuses to enable the capability without readiness.
    let before = logical(&gated).await;
    let forced = Box::pin(gated.transact(
        WorkerPull::invocation_deadline(),
        true,
        None,
        |_, _, _, _| Ok(Decision::changed((), Vec::new(), None).with_capability(CAPABILITY)),
    ))
    .await
    .err()
    .unwrap();
    assert!(format!("{forced:?}").contains("is not ready on this compactor"));
    assert_eq!(logical(&gated).await, before);

    let active = host.activate_wake_delivery().await.unwrap();
    assert_eq!(active.capability, CAPABILITY);
    let (state, fold) = selected(&host).await;
    assert!(state.events.is_empty() && attempts(&fold, "run").is_empty());
    assert_eq!(host.pending_wakes().await.unwrap(), pending);
    let activated = current(&host.storage).await.1;
    assert_eq!(host.activate_wake_delivery().await.unwrap(), active);
    assert_eq!(current(&host.storage).await.1, activated);

    // Activation does not make a host ready. A gated host keeps its other behavior.
    assert!(gated.deliver_wake(wake).await.is_err());
    gated.accept_plan(&plan("later", 1)).await.unwrap();
    assert_eq!(gated.pending_wakes().await.unwrap().len(), 2);

    let delivered = host.deliver_wake(wake).await.unwrap();
    assert_eq!(delivered.dispatched.len(), 1);
    let (_, fold) = selected(&host).await;
    assert_eq!(attempts(&fold, "run"), [1]);
    assert!(attempts(&fold, "later").is_empty());
}

/// The selected state a contested delivery leaves behind, read through the claim-aware
/// reader. It compares logical pointer values, never raw pointer bytes, because each pointer
/// claim rewrites the claim envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ContestedState {
    logical: Vec<u8>,
    manifest_id: String,
    revision: String,
    proof: Option<String>,
    pending: bool,
    acknowledgement: Option<WakeAcknowledgement>,
    outbox: BTreeMap<String, (String, u32)>,
}

async fn selected_wake(host: &WorkerPull) -> ContestedState {
    let (pointer, _) = current(&host.storage).await;
    let (manifest, fold) = host.compactor.load_state().await.unwrap();
    assert_eq!(
        pointer.selected().unwrap().manifest_id,
        manifest.manifest_id
    );
    let state = manifest.worker_pull.unwrap();
    let wake = state.accepted_runs["run"].wake.clone().unwrap();
    ContestedState {
        logical: pointer.logical_bytes.to_vec(),
        manifest_id: manifest.manifest_id,
        revision: manifest.revision_ulid,
        proof: state.wake_selections.get("run").cloned(),
        pending: wake.pending,
        acknowledgement: wake.acknowledgement,
        outbox: fold
            .dispatch_outbox
            .iter()
            .map(|(id, row)| (id.clone(), (row.run_id.clone(), row.attempt)))
            .collect(),
    }
}

/// Accepts one keyed runnable plan on a delivery-ready host and returns its selected wake.
async fn accepted_wake(backend: &Arc<FaultBackend>) -> (WorkerPull, AcceptedWake, ContestedState) {
    let host = ready(backend);
    let revision = host.accept_plan(&plan("run", 1)).await.unwrap();
    host.activate_wake_delivery().await.unwrap();
    let [wake] = <[_; 1]>::try_from(host.pending_wakes().await.unwrap()).unwrap();
    assert_eq!(
        wake,
        AcceptedWake {
            tenant: "tenant".into(),
            workspace: "pull".into(),
            run_id: "run".into(),
            plan_id: "plan-run".into(),
            delivery_id: "wake:run:1".into(),
            generation: 1,
            acceptance_revision: revision,
        }
    );
    let accepted = selected_wake(&host).await;
    assert!(accepted.pending && accepted.acknowledgement.is_none());
    assert!(accepted.outbox.is_empty() && accepted.proof.is_some());
    (host, wake, accepted)
}

fn refused(result: &PullResult<WakeDelivery>, expected: &str) {
    assert!(
        matches!(result, Err(PullError::Authority(Error::Core(arco_core::Error::PreconditionFailed { message }))) if message == expected),
        "{result:?}"
    );
}

fn acknowledgement_of(wake: &AcceptedWake, delivered: &WakeDelivery) -> WakeAcknowledgement {
    WakeAcknowledgement {
        generation: wake.generation,
        acceptance_revision: wake.acceptance_revision.clone(),
        dispatched: delivered.dispatched.clone(),
        acknowledged_at: delivered.acknowledged_at,
    }
}

/// A fresh host sees exactly the expected selection, no pending wake, and replays the
/// recorded delivery by identity, through the library and the control route, without a
/// new publication.
async fn assert_settled(
    backend: &Arc<FaultBackend>,
    wake: &AcceptedWake,
    expected: &ContestedState,
    delivered: &WakeDelivery,
) {
    let fresh = ready(backend);
    assert_eq!(&selected_wake(&fresh).await, expected);
    let dispatch = <[_; 1]>::try_from(delivered.dispatched.clone()).unwrap();
    assert_eq!(
        expected.outbox.iter().collect::<Vec<_>>(),
        [(&dispatch[0], &("run".to_owned(), 1))]
    );
    assert_eq!(attempts(&selected(&fresh).await.1, "run"), [1]);
    assert!(fresh.pending_wakes().await.unwrap().is_empty());
    assert_eq!(&fresh.deliver_wake(wake).await.unwrap(), delivered);
    let control = config().control_token.expose_str().to_owned();
    let (status, replay) = post(&fresh.router(), "/wakes/deliver", &control, wake).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, serde_json::to_value(delivered).unwrap());
    assert_eq!(&selected_wake(&fresh).await, expected);
}

/// Pause point: delivery A's final conditional pointer PUT, after its dispatch and
/// acknowledgement candidate exists and before the CAS applies. Delivery B, a separate host
/// with the same configuration and key, takes a newer pointer claim and delivers the same wake.
/// A's resumed CAS must fail closed and leave B's selection in place.
///
/// Tokio time is paused, so a stalled run cannot spend A's invocation deadline. Paused time
/// advances only when every task is idle; the test checks that it did not during the takeover.
#[tokio::test(start_paused = true)]
async fn stale_wake_delivery_fails_closed_under_pointer_takeover() {
    let backend = backend();
    let (first, wake, accepted) = accepted_wake(&backend).await;
    let second = ready(&backend);

    backend.arm(Fault::ArmPausePublication);
    let invoked = tokio::time::Instant::now();
    let (late, (paused_version, won_version, writes, delivered, won)) = tokio::join!(
        first.deliver_wake(&wake),
        Box::pin(async {
            tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
                .await
                .unwrap();
            // A's actual final PUT, with the candidate and CAS token it already chose.
            let (path, candidate, condition) = backend.delayed_put.lock().unwrap().take().unwrap();
            assert!(path.ends_with(orchestration_manifest_pointer_path()));
            let (paused, paused_version) = current(&first.storage).await;
            assert_eq!(paused.logical_bytes.to_vec(), accepted.logical);
            assert!(
                matches!(&condition, WritePrecondition::MatchesVersion(version) if *version == paused_version)
            );
            let proposed = crate::orchestration::compactor::pointer::decode(candidate).unwrap();
            assert_eq!(proposed.claim(), paused.claim());
            assert_ne!(proposed.logical_bytes, paused.logical_bytes);
            // The unselected candidate already holds A's dispatch and acknowledgement.
            let candidate = second
                .compactor
                .manifest_for_pointer(&proposed.logical)
                .await
                .unwrap();
            let fold = second
                .compactor
                .load_manifest_projection(&candidate)
                .await
                .unwrap();
            assert_eq!(attempts(&fold, "run"), [1]);
            let identity = &candidate.worker_pull.as_ref().unwrap().accepted_runs["run"];
            let staged = identity.wake.as_ref().unwrap();
            assert!(!staged.pending);
            let staged_ack = staged.acknowledgement.as_ref().unwrap();
            assert_eq!(
                (staged_ack.generation, &staged_ack.acceptance_revision),
                (1, &wake.acceptance_revision)
            );
            // Its recorded dispatch is the candidate's single attempt-1 dispatch.
            let staged_dispatch: Vec<_> = fold
                .dispatch_outbox
                .iter()
                .filter(|(_, row)| row.run_id == "run" && row.attempt == 1)
                .map(|(id, _)| id.clone())
                .collect();
            assert_eq!(staged_dispatch.len(), 1);
            assert_eq!(staged_ack.dispatched, staged_dispatch);

            // B takes the fence over the paused writer under a newer pointer claim.
            lock(&second.storage).force_break().await.unwrap();
            let delivered = second.deliver_wake(&wake).await.unwrap();
            let (taken, won_version) = current(&second.storage).await;
            assert!(taken.claim().unwrap().0 > paused.claim().unwrap().0);
            let won = selected_wake(&second).await;
            assert_ne!(won.logical, accepted.logical);
            assert_ne!(won.logical, proposed.logical_bytes.to_vec());
            assert_ne!(won.revision, candidate.revision_ulid);
            assert!(!won.pending);
            assert_eq!(
                won.acknowledgement,
                Some(acknowledgement_of(&wake, &delivered))
            );
            assert_eq!(won.proof, accepted.proof);
            backend.take_lock_acquisitions();
            let writes = backend.pointer_writes.lock().unwrap().len();
            assert_eq!(invoked.elapsed(), Duration::ZERO);
            backend.resume.notify_one();
            (paused_version, won_version, writes, delivered, won)
        })
    );

    // A returns the re-evaluation precondition. It does not reacquire, retry or publish.
    refused(&late, PULL_RECHECK);
    assert_eq!(backend.take_lock_acquisitions(), 0);
    assert_eq!(backend.pointer_writes.lock().unwrap().len(), writes + 1);
    let last = backend.pointer_writes.lock().unwrap().last().cloned();
    assert!(matches!(
        last,
        Some((WritePrecondition::MatchesVersion(expected), WriteResult::PreconditionFailed { current_version }))
            if expected == paused_version && current_version == won_version
    ));
    assert_eq!(current(&second.storage).await.1, won_version);
    assert_eq!(selected_wake(&second).await, won);

    drop((first, second));
    Box::pin(assert_settled(&backend, &wake, &won, &delivered)).await;
}

/// Pause point: delivery A's selection CAS has applied, but A has not replied. Delivery B,
/// under a newer pointer claim, recovers A's recorded outcome without a second dispatch or
/// acknowledgement, and A's late reply is refused.
///
/// Tokio time is paused, so a stalled run cannot spend A's invocation deadline. Paused time
/// advances only when every task is idle; the test checks that it did not during the takeover.
#[tokio::test(start_paused = true)]
async fn lost_wake_delivery_reply_is_recovered_under_a_newer_claim() {
    let backend = backend();
    let (first, wake, accepted) = accepted_wake(&backend).await;
    let second = ready(&backend);

    backend.arm(Fault::ArmPausePublicationAck);
    let invoked = tokio::time::Instant::now();
    let (late, (selected_by_a, recovered)) = tokio::join!(
        first.deliver_wake(&wake),
        Box::pin(async {
            tokio::time::timeout(OPERATION_TIMEOUT, backend.arrived.notified())
                .await
                .unwrap();
            let (paused, _) = current(&first.storage).await;
            // A's dispatch and acknowledgement are already selected.
            let selected_by_a = selected_wake(&second).await;
            assert_ne!(selected_by_a.logical, accepted.logical);
            assert!(!selected_by_a.pending);
            assert_eq!(selected_by_a.proof, accepted.proof);
            let ack = selected_by_a.acknowledgement.clone().unwrap();
            assert_eq!(
                (
                    ack.generation,
                    &ack.acceptance_revision,
                    ack.dispatched.len()
                ),
                (1, &wake.acceptance_revision, 1)
            );

            lock(&second.storage).force_break().await.unwrap();
            let recovered = second.deliver_wake(&wake).await.unwrap();
            let (taken, _) = current(&second.storage).await;
            assert!(taken.claim().unwrap().0 > paused.claim().unwrap().0);
            assert_eq!(selected_wake(&second).await, selected_by_a);
            assert_eq!(second.deliver_wake(&wake).await.unwrap(), recovered);
            assert_eq!(invoked.elapsed(), Duration::ZERO);
            backend.resume.notify_one();
            (selected_by_a, recovered)
        })
    );

    refused(
        &late,
        "orchestration pointer no longer matches the pinned claim",
    );
    assert_eq!(recovered.wake, wake);
    assert_eq!(
        selected_by_a.acknowledgement,
        Some(acknowledgement_of(&wake, &recovered))
    );
    assert_eq!(selected_wake(&second).await, selected_by_a);

    drop((first, second));
    Box::pin(assert_settled(&backend, &wake, &selected_by_a, &recovered)).await;
}

#[tokio::test]
async fn repair_plan_requires_control_readiness_and_activation_even_if_no_wakes_remain() {
    let backend = backend();
    let host = ready(&backend);
    let get = |router: Router, token: String| async move {
        let request = Request::get("/wakes/repair-plan")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        router.oneshot(request).await.unwrap()
    };
    let control = config().control_token.expose_str().to_owned();
    let session = config().sessions["left"].expose_str().to_owned();
    let ordinary = WorkerPull::new(storage(), config()).unwrap();
    assert_eq!(
        get(ordinary.router(), control.clone()).await.status(),
        StatusCode::NOT_FOUND
    );
    host.accept_plan(&plan("one", 1)).await.unwrap();
    let accepted = current(&host.storage).await.1;
    assert_eq!(
        get(host.router(), control.clone()).await.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(current(&host.storage).await.1, accepted);
    host.activate_wake_delivery().await.unwrap();
    let wake = host.pending_wakes().await.unwrap().pop().unwrap();
    host.deliver_wake(&wake).await.unwrap();
    let selected = current(&host.storage).await.1;
    assert_eq!(
        get(open(&backend).router(), control.clone()).await.status(),
        StatusCode::CONFLICT
    );
    for router in [host.router(), host.execution_router()] {
        assert_eq!(
            get(router.clone(), session.clone()).await.status(),
            StatusCode::UNAUTHORIZED
        );
        let response = get(router, control.clone()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let hint = serde_json::from_slice::<WakeRepairPlan>(&body).unwrap();
        assert_eq!(hint.pending_wakes, 0);
        assert!(hint.next_wake.is_none());
        assert_eq!(hint.waiting_dispatches, 1);
        assert_eq!(hint.pull_slots, 1);
        assert!(!hint.advance_due);
        assert!(hint.next_deadline.is_none());
    }
    // No pointer claim, even when there is a dispatch to recover.
    assert_eq!(current(&host.storage).await.1, selected);
}

#[tokio::test]
async fn repair_tracks_capacity_and_reclaims_an_expired_start_without_a_new_dispatch() {
    let backend = backend();
    let clock = ManualClock::new();
    let reopen = || clock.attach(ready(&backend));
    let host = reopen();
    host.activate_wake_delivery().await.unwrap();
    host.accept_plan(&plan("run", 2)).await.unwrap();
    let accepted = host.wake_repair_plan().await.unwrap();
    assert_eq!(accepted.pending_wakes, 1);
    assert!(accepted.advance_due);
    assert_eq!(accepted.pull_slots, 0);
    let wake = accepted.next_wake.unwrap();
    host.deliver_wake(&wake).await.unwrap();
    // Simulate loss of the delivery reply AND the driver process.
    drop(host);
    let host = reopen();
    assert!(host.pending_wakes().await.unwrap().is_empty());
    let dispatch = host.wake_repair_plan().await.unwrap();
    assert_eq!(dispatch.waiting_dispatches, 2);
    assert_eq!(dispatch.pull_slots, 1);
    let original = grant(host.claim("left", "original").await.unwrap());
    drop(host);
    let host = reopen();
    let busy = host.wake_repair_plan().await.unwrap();
    assert_eq!(busy.waiting_dispatches, 1);
    assert_eq!(busy.pull_slots, 0);
    assert_eq!(busy.next_deadline, Some(original.start_before));
    assert!(!busy.advance_due);
    clock.jump(15);
    assert!(host.wake_repair_plan().await.unwrap().advance_due);
    host.advance().await.unwrap();
    let recovered = host.wake_repair_plan().await.unwrap();
    assert_eq!(recovered.waiting_dispatches, 2);
    assert_eq!(recovered.pull_slots, 1);
    let retry = grant(host.claim("right", "replacement").await.unwrap());
    assert!(retry.generation > original.generation);
    assert_eq!(retry.envelope.attempt_id, original.envelope.attempt_id);
    assert!(matches!(
        host.claim("left", "original").await.unwrap(),
        ClaimReply::Superseded
    ));
    assert_eq!(attempts(&selected(&host).await.1, "run"), [1, 1]);

    host.cancel_run(CancelRunRequest {
        run_id: "run".into(),
        reason: None,
        requested_by: "operator".into(),
    })
    .await
    .unwrap();
    let cancelled = host.wake_repair_plan().await.unwrap();
    assert_eq!(cancelled.waiting_dispatches, 0);
    assert_eq!(cancelled.pull_slots, 0);
}

#[tokio::test]
async fn repair_tracks_a_running_lease_and_the_persisted_retry_deadline() {
    let backend = backend();
    let clock = ManualClock::new();
    let reopen = || clock.attach(ready(&backend));
    let host = reopen();
    host.activate_wake_delivery().await.unwrap();
    host.accept_plan(&plan("run", 1)).await.unwrap();
    let wake = host.wake_repair_plan().await.unwrap().next_wake.unwrap();
    host.deliver_wake(&wake).await.unwrap();
    let claimed = grant(host.claim("left", "first").await.unwrap());
    assert_eq!(
        callback(
            &host,
            &claimed,
            "started",
            &started_request(&claimed, "left")
        )
        .await
        .0,
        StatusCode::OK
    );
    let running = host.wake_repair_plan().await.unwrap();
    assert_eq!(
        running.next_deadline,
        Some((host.clock)() + TimeDelta::seconds(12))
    );
    assert_eq!(running.pull_slots, 0);
    clock.jump(13);
    host.advance().await.unwrap();
    drop(host);
    let host = reopen();
    let retry = host.wake_repair_plan().await.unwrap();
    assert!(!retry.advance_due);
    assert_eq!(retry.pull_slots, 0);
    assert_eq!(
        retry.next_deadline,
        Some((host.clock)() + TimeDelta::seconds(30))
    );
    clock.jump(29);
    assert!(!host.wake_repair_plan().await.unwrap().advance_due);
    clock.jump(1);
    assert!(host.wake_repair_plan().await.unwrap().advance_due);
    host.advance().await.unwrap();
    let after = host.wake_repair_plan().await.unwrap();
    assert_eq!(after.pull_slots, 1);
    let second = grant(host.claim("right", "retry").await.unwrap());
    assert_eq!(second.envelope.attempt, 2);
}

#[tokio::test]
#[ignore = "requires python3 and loopback sockets"]
async fn operator_repair_driver_rediscovery_and_deadlines_over_http() {
    let backend = backend();
    let clock = ManualClock::new();
    let host = clock.attach(ready(&backend));
    host.activate_wake_delivery().await.unwrap();
    host.accept_plan(&plan("first", 1)).await.unwrap();
    host.accept_plan(&plan("second", 1)).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().nest("/worker-pull", host.router());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let invoke = || async {
        let output = tokio::process::Command::new("python3")
            .args([
                "-B",
                "examples/operator_owned_worker_pull/deliver_accepted_wakes.py",
                "--repair-once",
                "--endpoint",
                &origin,
                "--attempts",
                "1",
            ])
            .env("ARCO_PULL_BEARER", config().control_token.expose_str())
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(!stdout.contains(config().control_token.expose_str()));
        let event: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
        assert_eq!(event["event"], "repair");
        event
    };
    let first = invoke().await;
    assert_eq!(first["pendingWakes"], 1);
    assert_eq!(first["pullSlots"], 1);
    let second = invoke().await;
    assert_eq!(second["pendingWakes"], 0);
    assert_eq!(second["waitingDispatches"], 2);
    let unchanged = current(&host.storage).await.1;
    assert_eq!(invoke().await, second);
    assert_eq!(current(&host.storage).await.1, unchanged);
    let lease = grant(host.claim("left", "crashed").await.unwrap());
    let busy = invoke().await;
    assert_eq!(busy["pullSlots"], 0);
    assert_eq!(busy["nextDeadline"], serde_json::json!(lease.start_before));
    clock.jump(16);
    let recovered = invoke().await;
    assert_eq!(recovered["waitingDispatches"], 2);
    assert_eq!(recovered["pullSlots"], 1);
    assert_eq!(recovered["advanceDue"], false);
    assert_eq!(recovered["nextDeadline"], Value::Null);
    server.abort();
}

#[cfg(unix)]
#[path = "wake_restart.rs"]
mod restart;

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires python3, process control and loopback sockets"]
async fn operator_repair_launches_one_worker_after_driver_dies_before_receiving_ack() {
    restart::drill().await;
}
