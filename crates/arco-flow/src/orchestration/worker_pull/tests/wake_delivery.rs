//! Identity fence, convergence and durable cuts of accepted-wake delivery.

use super::pointer_takeover::{current, lock};
use super::*;
use crate::orchestration::fold_capabilities::WORKER_PULL_WAKE_ACKNOWLEDGEMENT_V1 as CAPABILITY;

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
