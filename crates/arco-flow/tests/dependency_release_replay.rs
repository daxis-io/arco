//! Replay of accepted run histories under the dependency-release rules.
//!
//! The first case folds a run accepted before the verified-output dependency
//! release rule existed. Its accepted plan and history have the old shape: the
//! frozen run event carries no dependency-release binding. ADR-020 forbids
//! changing the meaning of persisted events through an unversioned fold
//! change, so this history must fold to exactly the projection the fold
//! produced before the rule was added.
//! `fixtures/dependency_release_legacy_fold_v1.json` is that projection,
//! captured from the fold at base revision `f4e5ba26` (before the rule
//! existed) and compared here row for row.
//!
//! The second case binds the rule to the same plan and drives it through the
//! compactor, so the binding must survive the Parquet projection and a late
//! verification must release dependents in a later compaction.

// Test-target lint scope (#331): helpers signal failure by panicking.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arco_core::{MemoryBackend, ScopedStorage};
use arco_flow::orchestration::LedgerWriter;
use arco_flow::orchestration::accepted_plan::{AcceptedRunPlan, load_accepted_run_plan};
use arco_flow::orchestration::compactor::{
    FoldState, LedgerRebuildManifest, MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES,
    MANIFEST_SCHEMA_VERSION_WORKER_PULL, MicroCompactor, PartitionStatusRow, RunState, TaskState,
};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, OutputVisibilityState, OutputVisibilityUpdate,
    TaskDef, TaskOutcome, TriggerInfo,
};
use arco_flow::orchestration::flow_service::append_events_and_compact;
use arco_flow::orchestration::fold_capabilities::{
    DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1, PARTITION_MATERIALIZATION_ORDER_V1, manifest_supports,
};
use arco_worker_contract::{ErrorCategory, PublicationDescriptor, TaskError, TaskOutput};
use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::Value;
use ulid::Ulid;

const TENANT: &str = "tenant";
const WORKSPACE: &str = "workspace";
const RUN: &str = "run_legacy_release";
const PLAN: &str = "plan_legacy_release";
const PARTITION: &str = "2026-11-30";
const UP: &str = "analytics.up";
const SIDE: &str = "analytics.side";
const DOWN: &str = "analytics.down";
const TAIL: &str = "analytics.tail";

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 30, 12, 0, 0).unwrap()
}

/// Deterministic event identity and time for the `seq`-th ledger fact.
fn event(seq: u64, data: OrchestrationEventData) -> OrchestrationEvent {
    let timestamp = base_time() + Duration::seconds(i64::try_from(seq).unwrap());
    let millis = u64::try_from(timestamp.timestamp_millis()).unwrap();
    let mut event = OrchestrationEvent::new_with_timestamp(TENANT, WORKSPACE, data, timestamp);
    event.event_id = Ulid::from_parts(millis, u128::from(seq)).to_string();
    event
}

fn task(key: &str, depends_on: &[&str], requires_visible_output: bool) -> TaskDef {
    TaskDef {
        key: key.into(),
        depends_on: depends_on.iter().map(|key| (*key).to_string()).collect(),
        asset_key: Some(key.into()),
        partition_key: Some(PARTITION.into()),
        max_attempts: 3,
        heartbeat_timeout_sec: 300,
        requires_visible_output,
    }
}

/// An accepted plan in the shape every plan had before the dependency-release
/// binding existed: version 1, and no fold capabilities on the run event.
fn old_shape_plan() -> AcceptedRunPlan {
    old_shape_plan_with_labels(&[])
}

fn old_shape_plan_with_labels(client_labels: &[(&str, &str)]) -> AcceptedRunPlan {
    let mut labels = HashMap::from([("team".to_string(), "analytics".to_string())]);
    labels.extend(
        client_labels
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
    );
    let run = event(
        0,
        OrchestrationEventData::RunTriggered {
            run_id: RUN.into(),
            plan_id: PLAN.into(),
            trigger: TriggerInfo::Manual {
                user_id: "user".into(),
            },
            root_assets: vec![TAIL.into()],
            run_key: Some("legacy-release".into()),
            labels,
            code_version: Some("legacy-v1".into()),
        },
    );
    let plan = event(
        1,
        OrchestrationEventData::PlanCreated {
            run_id: RUN.into(),
            plan_id: PLAN.into(),
            tasks: vec![
                task(UP, &[], true),
                task(SIDE, &[], false),
                task(DOWN, &[UP, SIDE], true),
                task(TAIL, &[DOWN], true),
            ],
        },
    );
    AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        events: vec![run, plan],
        task_payloads: [UP, SIDE, DOWN, TAIL]
            .into_iter()
            .map(|key| (key.to_string(), serde_json::json!({"asset": key})))
            .collect(),
    }
}

fn attempt_id(task_key: &str, attempt: u32) -> String {
    format!("{task_key}-attempt-{attempt}")
}

fn dispatched(seq: u64, task_key: &str, attempt: u32) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::DispatchRequested {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_queue: "default-queue".into(),
            dispatch_id: format!("dispatch:{RUN}:{task_key}:{attempt}"),
        },
    )
}

fn started(seq: u64, task_key: &str, attempt: u32) -> OrchestrationEvent {
    event(
        seq,
        OrchestrationEventData::TaskStarted {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_id: "worker".into(),
        },
    )
}

fn descriptor(task_key: &str) -> PublicationDescriptor {
    let checksum = format!("{:064x}", task_key.len());
    PublicationDescriptor {
        version: 1,
        manifest_id: format!("sha256:{checksum}"),
        object_path: format!("outputs/{task_key}.parquet"),
        object_version: "v1".into(),
        checksum_sha256: checksum.clone(),
        byte_size: 64,
        format: "parquet".into(),
        schema_ref: format!("sha256:{checksum}#parquet-schema"),
        owner_evidence: None,
    }
}

fn output(task_key: &str, publication: Option<PublicationDescriptor>) -> TaskOutput {
    TaskOutput {
        materialization_id: Some(format!("mat-{task_key}")),
        row_count: Some(1),
        byte_size: Some(64),
        output_path: Some(format!("outputs/{task_key}.parquet")),
        delta_table: None,
        delta_version: None,
        delta_partition: None,
        output_visibility_state: None,
        published_at: None,
        publish_error: None,
        publication,
    }
}

/// A completion as the push callback records it: successful outputs carry a
/// pending visibility update when the task requires a visible output.
fn completed(
    seq: u64,
    task_key: &str,
    attempt: u32,
    outcome: TaskOutcome,
    publication: Option<PublicationDescriptor>,
    requires_visible_output: bool,
) -> OrchestrationEvent {
    let succeeded = outcome == TaskOutcome::Succeeded;
    let output_visibility =
        (succeeded && (publication.is_some() || requires_visible_output)).then(|| {
            OutputVisibilityUpdate {
                visibility_state: OutputVisibilityState::Pending,
                published_at: None,
                publish_error: None,
                publication: publication.clone(),
            }
        });
    let error = (!succeeded).then(|| TaskError {
        category: ErrorCategory::Infrastructure,
        message: "transient".into(),
        stack_trace: None,
        retryable: Some(true),
    });
    event(
        seq,
        OrchestrationEventData::TaskCompletionRecorded {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            worker_id: "worker".into(),
            outcome,
            materialization_id: succeeded.then(|| format!("mat-{task_key}")),
            error_message: (!succeeded).then(|| "transient".to_string()),
            output: succeeded.then(|| output(task_key, publication)),
            error,
            metrics: None,
            cancelled_during_phase: None,
            partial_progress_json: None,
            asset_key: Some(task_key.into()),
            partition_key: Some(PARTITION.into()),
            code_version: Some("legacy-v1".into()),
            output_visibility,
        },
    )
}

fn visibility(
    seq: u64,
    task_key: &str,
    attempt: u32,
    state: OutputVisibilityState,
    publish_error: Option<&str>,
) -> OrchestrationEvent {
    let published_at =
        (state == OutputVisibilityState::Visible).then(|| base_time() + Duration::hours(1));
    event(
        seq,
        OrchestrationEventData::TaskOutputVisibilityChanged {
            run_id: RUN.into(),
            task_key: task_key.into(),
            attempt,
            attempt_id: attempt_id(task_key, attempt),
            visibility_state: state,
            published_at,
            publish_error: publish_error.map(ToString::to_string),
            publication: Some(descriptor(task_key)),
        },
    )
}

/// Worker history recorded under the old rule. `analytics.down` and
/// `analytics.tail` were dispatched while their upstream outputs were still
/// pending verification, and `analytics.up` later failed verification.
fn old_history() -> Vec<OrchestrationEvent> {
    use OutputVisibilityState::{Failed, Visible};
    use TaskOutcome::{Failed as Fail, Succeeded};
    vec![
        dispatched(10, UP, 1),
        dispatched(11, SIDE, 1),
        started(12, UP, 1),
        started(13, SIDE, 1),
        completed(14, SIDE, 1, Fail, None, false),
        dispatched(15, SIDE, 2),
        started(16, SIDE, 2),
        completed(17, SIDE, 2, Succeeded, None, false),
        // A missing publication: computation succeeded, output stays pending.
        completed(18, UP, 1, Succeeded, None, true),
        dispatched(19, DOWN, 1),
        started(20, DOWN, 1),
        completed(21, DOWN, 1, Succeeded, Some(descriptor(DOWN)), true),
        dispatched(22, TAIL, 1),
        visibility(23, DOWN, 1, Visible, None),
        visibility(24, UP, 1, Failed, Some("publication checksum mismatch")),
        started(25, TAIL, 1),
        completed(26, TAIL, 1, Succeeded, Some(descriptor(TAIL)), true),
        visibility(27, TAIL, 1, Visible, None),
    ]
}

/// The projection rows a fold produces, keyed and ordered deterministically.
fn snapshot(state: &FoldState) -> Value {
    fn rows<K: Ord + ToString, V: serde::Serialize>(rows: BTreeMap<K, &V>) -> Value {
        Value::Object(
            rows.into_iter()
                .map(|(key, row)| (key.to_string(), serde_json::to_value(row).unwrap()))
                .collect(),
        )
    }
    serde_json::json!({
        "runs": rows(state.runs.iter().map(|(k, v)| (k.clone(), v)).collect()),
        "tasks": rows(
            state
                .tasks
                .iter()
                .map(|((run, task), v)| (format!("{run}/{task}"), v))
                .collect()
        ),
        "dep_satisfaction": rows(
            state
                .dep_satisfaction
                .iter()
                .map(|((run, up, down), v)| (format!("{run}/{up}->{down}"), v))
                .collect()
        ),
        "partition_status": rows(
            state
                .partition_status
                .iter()
                .map(|((asset, partition), v)| (format!("{asset}@{partition}"), v))
                .collect()
        ),
        "dispatch_outbox": rows(state.dispatch_outbox.iter().map(|(k, v)| (k.clone(), v)).collect()),
        "catalog_run_index": rows(
            state
                .catalog_run_index
                .iter()
                .map(|((org, ws, run, task), v)| (format!("{org}/{ws}/{run}/{task}"), v))
                .collect()
        ),
        "idempotency_keys": rows(state.idempotency_keys.iter().map(|(k, v)| (k.clone(), v)).collect()),
    })
}

#[tokio::test]
async fn old_shape_history_folds_to_the_pre_rule_projection() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let sha256 = old_shape_plan().persist(&storage, RUN, PLAN).await.unwrap();
    let accepted = load_accepted_run_plan(&storage, RUN, PLAN, &sha256)
        .await
        .unwrap();

    let mut state = FoldState::new();
    for event in accepted
        .publication_events(&sha256)
        .iter()
        .chain(old_history().iter())
    {
        state.fold_event(event);
    }

    let expected: Value = serde_json::from_slice(include_bytes!(
        "fixtures/dependency_release_legacy_fold_v1.json"
    ))
    .unwrap();
    assert_eq!(snapshot(&state), expected);
}

/// Before the binding existed, clients could submit any run label, including
/// `arco.dependency_release: verified-output-v1`, which an earlier revision of
/// this change used as the binding. A historical run carrying that exact label
/// must still fold exactly as the pre-rule fold did.
#[tokio::test]
async fn historical_run_with_the_formerly_valid_label_replays_identically() {
    const CLIENT_LABEL: (&str, &str) = ("arco.dependency_release", "verified-output-v1");
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let sha256 = old_shape_plan_with_labels(&[CLIENT_LABEL])
        .persist(&storage, RUN, PLAN)
        .await
        .unwrap();
    let accepted = load_accepted_run_plan(&storage, RUN, PLAN, &sha256)
        .await
        .unwrap();

    let mut state = FoldState::new();
    for event in accepted
        .publication_events(&sha256)
        .iter()
        .chain(old_history().iter())
    {
        state.fold_event(event);
    }
    assert!(state.runs[RUN].fold_capabilities.is_empty());

    // Only the run's own labels differ from the pre-rule projection.
    let mut actual = snapshot(&state);
    let labels = &mut actual["runs"][RUN]["labels"];
    assert_eq!(labels[CLIENT_LABEL.0], CLIENT_LABEL.1);
    let expected: Value = serde_json::from_slice(include_bytes!(
        "fixtures/dependency_release_legacy_fold_v1.json"
    ))
    .unwrap();
    *labels = expected["runs"][RUN]["labels"].clone();
    assert_eq!(actual, expected);
}

/// Binding the rule marks both frozen events, so task events a replay folds
/// before the run event follow the plan's binding.
#[tokio::test]
async fn binding_marks_the_run_and_plan_events() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let plan = old_shape_plan().with_verified_output_release().unwrap();
    assert!(plan.binds_verified_output_release());
    for event in &plan.events {
        assert_eq!(
            event.fold_capabilities,
            BTreeSet::from([DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string()]),
            "{}",
            event.event_type
        );
    }
    let sha256 = plan.persist(&storage, RUN, PLAN).await.unwrap();
    let stored = load_accepted_run_plan(&storage, RUN, PLAN, &sha256)
        .await
        .unwrap();
    assert!(stored.publication_events(&sha256).iter().all(|event| {
        event
            .fold_capabilities
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    }));
}

/// The run and plan events carry the identical binding: both bound or both
/// unbound. A plan bound on only one of them is refused when it is frozen, and
/// one already stored (as earlier revisions of this change froze run-only
/// bindings) fails closed when it is recovered, so its events are never folded
/// under either rule.
#[tokio::test]
async fn a_plan_must_bind_both_events_or_neither() {
    use sha2::Digest as _;
    const MISMATCH: &str = "the run and plan events bind different fold capabilities";
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let unbind_plan_event = |plan: &mut AcceptedRunPlan| {
        plan.events
            .iter_mut()
            .find(|event| matches!(event.data, OrchestrationEventData::PlanCreated { .. }))
            .unwrap()
            .fold_capabilities
            .clear();
    };

    let mut plan_only = old_shape_plan();
    plan_only
        .events
        .iter_mut()
        .find(|event| matches!(event.data, OrchestrationEventData::PlanCreated { .. }))
        .unwrap()
        .fold_capabilities
        .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
    let error = plan_only.persist(&storage, RUN, PLAN).await.unwrap_err();
    assert!(error.to_string().contains(MISMATCH), "{error}");

    let mut run_only = old_shape_plan().with_verified_output_release().unwrap();
    unbind_plan_event(&mut run_only);
    assert!(run_only.binds_verified_output_release());
    let error = run_only.persist(&storage, RUN, PLAN).await.unwrap_err();
    assert!(error.to_string().contains(MISMATCH), "{error}");

    // A run-only plan already in storage is not recovered under either rule.
    let bytes = arco_core::canonical_json::to_canonical_bytes(&run_only).unwrap();
    let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
    storage
        .put_raw(
            &format!("accepted_plans/{PLAN}.json"),
            bytes::Bytes::from(bytes),
            arco_core::WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let error = load_accepted_run_plan(&storage, RUN, PLAN, &sha256)
        .await
        .unwrap_err();
    assert!(error.to_string().contains(MISMATCH), "{error}");
}

/// A compactor folds no event that depends on a fold capability it does not
/// implement, and refuses a manifest that records one. A capability-aware
/// build fails closed this way against a newer capability, as builds released
/// before the barrier do against `MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES`.
#[tokio::test]
async fn compactor_refuses_unimplemented_fold_capabilities() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let mut future_run = old_shape_plan().events.remove(0);
    future_run
        .fold_capabilities
        .insert("future_area.feature.v9".into());
    let error = append_events_and_compact(&ledger, None, vec![future_run])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("future_area.feature.v9"),
        "{error}"
    );
    let state = MicroCompactor::new(storage.clone())
        .load_state()
        .await
        .unwrap()
        .1;
    assert!(state.runs.is_empty(), "the event must not be folded");

    // A manifest that records a capability this build lacks halts compaction.
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    append_events_and_compact(&ledger, None, old_shape_plan().events)
        .await
        .unwrap();
    let pointer_bytes = storage
        .get_raw(arco_flow::orchestration_manifest_pointer_path())
        .await
        .unwrap();
    let pointer: Value = serde_json::from_slice(&pointer_bytes).unwrap();
    let manifest_path = pointer["manifest_path"].as_str().unwrap().to_string();
    let mut manifest: Value =
        serde_json::from_slice(&storage.get_raw(&manifest_path).await.unwrap()).unwrap();
    manifest["fold_capability_base_schema_version"] = manifest["schema_version"].clone();
    manifest["schema_version"] = MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES.into();
    manifest["fold_capabilities"] = serde_json::json!(["future_area.feature.v9"]);
    storage
        .put_raw(
            &manifest_path,
            bytes::Bytes::from(serde_json::to_vec(&manifest).unwrap()),
            arco_core::WritePrecondition::None,
        )
        .await
        .unwrap();
    let error = append_events_and_compact(&ledger, None, vec![dispatched(10, UP, 1)])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("future_area.feature.v9"),
        "{error}"
    );
}

#[tokio::test]
async fn bound_history_releases_dependents_only_after_verification_across_compactions() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let plan = old_shape_plan().with_verified_output_release().unwrap();
    let sha256 = plan.persist(&storage, RUN, PLAN).await.unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let load = || async {
        MicroCompactor::new(storage.clone())
            .load_state()
            .await
            .unwrap()
            .1
    };
    let task_state = |state: &FoldState, task_key: &str| {
        state.tasks[&(RUN.to_string(), task_key.to_string())].state
    };

    let mut first = plan.publication_events(&sha256);
    first.extend([
        dispatched(10, UP, 1),
        dispatched(11, SIDE, 1),
        started(12, UP, 1),
        started(13, SIDE, 1),
        completed(14, SIDE, 1, TaskOutcome::Succeeded, None, false),
        // Computation succeeded with no publication: the output is pending.
        completed(15, UP, 1, TaskOutcome::Succeeded, None, true),
    ]);
    append_events_and_compact(&ledger, None, first)
        .await
        .unwrap();

    let state = load().await;
    assert!(
        state.runs[RUN]
            .fold_capabilities
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    );
    // The compaction that folded the bound run enabled the capability on the
    // shared barrier: compactors released before it refuse this schema version.
    let manifest = MicroCompactor::new(storage.clone())
        .visible_manifest()
        .await
        .unwrap()
        .unwrap();
    assert!(manifest_supports(
        &manifest,
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
    ));
    assert_eq!(
        manifest.schema_version,
        MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES
    );
    assert_eq!(state.runs[RUN].state, RunState::Running);
    assert_eq!(task_state(&state, UP), TaskState::Succeeded);
    assert_eq!(task_state(&state, DOWN), TaskState::Blocked);
    assert_eq!(
        state.tasks[&(RUN.to_string(), DOWN.to_string())].deps_satisfied_count,
        1,
        "only the computation-only upstream is released"
    );
    let up_partition = &state.partition_status[&(UP.to_string(), PARTITION.to_string())];
    assert_eq!(up_partition.last_materialization_run_id, None);

    // The publication is verified later, in a separate compaction.
    append_events_and_compact(
        &ledger,
        None,
        vec![visibility(16, UP, 1, OutputVisibilityState::Visible, None)],
    )
    .await
    .unwrap();

    let state = load().await;
    assert_eq!(task_state(&state, DOWN), TaskState::Ready);
    assert_eq!(task_state(&state, TAIL), TaskState::Blocked);
    let up_partition = &state.partition_status[&(UP.to_string(), PARTITION.to_string())];
    assert_eq!(
        up_partition.last_materialization_run_id.as_deref(),
        Some(RUN)
    );
    assert_eq!(
        up_partition.last_materialization_at,
        Some(base_time() + Duration::hours(1))
    );
}

/// Appends `events` and compacts exactly them, as one callback's commit does.
async fn commit(
    ledger: &LedgerWriter,
    compactor: &MicroCompactor,
    events: Vec<OrchestrationEvent>,
) {
    let paths = events.iter().map(LedgerWriter::event_path).collect();
    ledger.append_all(events).await.unwrap();
    compactor.compact_events(paths).await.unwrap();
}

/// B1 (review r4): a late claim accepted after the completion, but minted with
/// a lower event ID by another API replica, stays bound when the projection is
/// reloaded from its L0 deltas. Lease-expiry readiness is off, so only the
/// dependency-release barrier makes these deltas keep acceptance order.
#[tokio::test]
async fn late_claim_with_a_lower_event_id_survives_reload_without_lease_readiness() {
    use arco_flow::orchestration::fold_capabilities::LEASE_EXPIRY_V1;

    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
    let ledger = LedgerWriter::new(storage.clone());
    // The writer establishes the barrier before the bound run.
    compactor
        .require_fold_capabilities(&BTreeSet::from([
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string()
        ]))
        .await
        .unwrap();
    let plan = old_shape_plan().with_verified_output_release().unwrap();
    let sha256 = plan.persist(&storage, RUN, PLAN).await.unwrap();
    let mut first = plan.publication_events(&sha256);
    first.extend([
        dispatched(10, UP, 1),
        dispatched(11, SIDE, 1),
        started(12, UP, 1),
        started(13, SIDE, 1),
        completed(14, SIDE, 1, TaskOutcome::Succeeded, None, false),
        // Replica A accepts the completion with no claim; its clock is ahead.
        completed(40, UP, 1, TaskOutcome::Succeeded, None, true),
    ]);
    let mut ledger_events = first.clone();
    commit(&ledger, &compactor, first).await;
    // Replica B then accepts the late claim, pending, with a lower event ID.
    let claim = vec![visibility(20, UP, 1, OutputVisibilityState::Pending, None)];
    ledger_events.extend(claim.clone());
    commit(&ledger, &compactor, claim).await;

    let reloaded = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
    let (manifest, state) = reloaded.load_state().await.unwrap();
    let up = &state.tasks[&(RUN.to_string(), UP.to_string())];
    assert_eq!(
        up.publication,
        Some(descriptor(UP)),
        "the late claim stays bound"
    );
    assert_eq!(
        up.output_visibility_state,
        Some(OutputVisibilityState::Pending)
    );
    assert_eq!(
        state.tasks[&(RUN.to_string(), DOWN.to_string())].state,
        TaskState::Blocked
    );
    assert!(!manifest_supports(&manifest, LEASE_EXPIRY_V1));
    assert!(manifest.l0_deltas.len() >= 2, "{:?}", manifest.l0_deltas);
    assert!(
        manifest
            .l0_deltas
            .iter()
            .all(|delta| delta.task_acceptance_ordered),
        "dependency-release deltas keep acceptance order"
    );

    // Verification, again with an event ID below the completion's, releases
    // the dependent after another reload.
    let verdict = vec![visibility(30, UP, 1, OutputVisibilityState::Visible, None)];
    ledger_events.extend(verdict.clone());
    commit(&ledger, &reloaded, verdict).await;
    let (_, state) = MicroCompactor::new(storage.clone())
        .with_lease_expiry_fold_support(false)
        .load_state()
        .await
        .unwrap();
    let up = &state.tasks[&(RUN.to_string(), UP.to_string())];
    assert_eq!(up.publication, Some(descriptor(UP)));
    assert_eq!(
        up.output_visibility_state,
        Some(OutputVisibilityState::Visible)
    );
    assert_eq!(
        state.tasks[&(RUN.to_string(), DOWN.to_string())].state,
        TaskState::Ready
    );
    // The verified output is materialized, versioned by the completion that
    // produced it rather than by the lower-ID verdict.
    let partition = &state.partition_status[&(UP.to_string(), PARTITION.to_string())];
    assert_eq!(partition.last_materialization_run_id.as_deref(), Some(RUN));
    assert_eq!(
        partition.last_materialization_at,
        Some(base_time() + Duration::hours(1))
    );
    assert_eq!(
        partition.last_materialization_code_version.as_deref(),
        Some("legacy-v1")
    );
    assert_eq!(
        partition.row_version,
        completed(40, UP, 1, TaskOutcome::Succeeded, None, true).event_id
    );

    // A clean rebuild of exactly these ledger events folds them in event-ID
    // order: the claim and the verdict before the completion they follow. It
    // reaches the live projection.
    let rebuilt = rebuild(ledger_events).await;
    assert_eq!(rebuilt.tasks, state.tasks, "task rows");
    assert_eq!(rebuilt.dep_satisfaction, state.dep_satisfaction, "edges");
    assert_eq!(
        rebuilt.partition_status, state.partition_status,
        "partitions"
    );
}

/// Rebuilds a projection from `events` in a fresh workspace with the
/// dependency-release barrier, as a clean ledger rebuild does: one compaction
/// that folds every event in event-ID order.
async fn rebuild(events: Vec<OrchestrationEvent>) -> FoldState {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let compactor = MicroCompactor::new(storage.clone()).with_lease_expiry_fold_support(false);
    compactor
        .require_fold_capabilities(&BTreeSet::from([
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string()
        ]))
        .await
        .unwrap();
    let event_paths = events.iter().map(LedgerWriter::event_path).collect();
    LedgerWriter::new(storage).append_all(events).await.unwrap();
    compactor
        .salvage_from_ledger_manifest(LedgerRebuildManifest { event_paths })
        .await
        .unwrap();
    compactor.load_state().await.unwrap().1
}

/// Writes the barrier, then appends bound ledger events without compacting
/// them, as a writer does before its own compaction request.
async fn barrier_then_bound_ledger_events(storage: &ScopedStorage) -> LedgerRebuildManifest {
    let compactor = MicroCompactor::new(storage.clone());
    compactor.compact_events(Vec::new()).await.unwrap();
    let required = BTreeSet::from([DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string()]);
    let barrier = compactor
        .require_fold_capabilities(&required)
        .await
        .unwrap();
    assert_eq!(barrier.events_processed, 0);

    let plan = old_shape_plan().with_verified_output_release().unwrap();
    let sha256 = plan.persist(storage, RUN, PLAN).await.unwrap();
    let mut events = plan.publication_events(&sha256);
    events.extend([
        dispatched(10, UP, 1),
        dispatched(11, SIDE, 1),
        started(12, UP, 1),
        started(13, SIDE, 1),
        completed(14, SIDE, 1, TaskOutcome::Succeeded, None, false),
        completed(15, UP, 1, TaskOutcome::Succeeded, None, true),
    ]);
    let event_paths = events.iter().map(LedgerWriter::event_path).collect();
    LedgerWriter::new(storage.clone())
        .append_all(events)
        .await
        .unwrap();
    LedgerRebuildManifest { event_paths }
}

/// The barrier is published before any bound event exists: a capability-only
/// publication at schema version 4 that records the requirement, folds no
/// event and advances no watermark. Compactors released before the barrier
/// refuse that schema version on `/compact` and on `/rebuild`, which reads the
/// same head manifest before folding. A capability-aware rebuild of bound
/// ledger events written after the barrier still applies the new rule.
#[tokio::test]
async fn barrier_precedes_bound_events_and_a_capability_aware_rebuild_replays_them() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger_paths = barrier_then_bound_ledger_events(&storage).await;
    let compactor = MicroCompactor::new(storage.clone());

    let barrier = compactor.visible_manifest().await.unwrap().unwrap();
    assert!(manifest_supports(
        &barrier,
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
    ));
    assert_eq!(
        barrier.schema_version,
        MANIFEST_SCHEMA_VERSION_FOLD_CAPABILITIES
    );
    // Compactors released before the barrier accept at most schema version 3.
    assert!(barrier.schema_version > MANIFEST_SCHEMA_VERSION_WORKER_PULL);
    assert!(
        barrier
            .publication_witness
            .as_ref()
            .is_some_and(|witness| witness.events.is_empty())
    );
    assert_eq!(barrier.watermarks.last_committed_event_id, None);
    // Re-establishing an existing barrier publishes nothing.
    let again = compactor
        .require_fold_capabilities(&barrier.fold_capabilities)
        .await
        .unwrap();
    assert_eq!(again.manifest_id, barrier.manifest_id);

    let replayed = compactor
        .salvage_from_ledger_manifest(ledger_paths)
        .await
        .unwrap();
    assert_eq!(replayed.events_processed, 8);
    let state = compactor.load_state().await.unwrap().1;
    assert!(
        state.runs[RUN]
            .fold_capabilities
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    );
    let down = &state.tasks[&(RUN.to_string(), DOWN.to_string())];
    assert_eq!(
        down.state,
        TaskState::Blocked,
        "up's output is still pending"
    );
    assert_eq!(down.deps_satisfied_count, 1);
    let head = compactor.visible_manifest().await.unwrap().unwrap();
    assert!(manifest_supports(
        &head,
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
    ));
}

/// The rebuild path of a compactor that lacks a required capability refuses the
/// head manifest before it folds anything. A build without
/// `dependency_release.verified_output.v1` meets the barrier the same way (it
/// refuses schema version 4), so here the head also requires a capability this
/// build does not implement and the same `/rebuild` code path is exercised.
#[tokio::test]
async fn rebuild_by_a_compactor_without_the_capability_fails_closed() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger_paths = barrier_then_bound_ledger_events(&storage).await;
    let pointer_bytes = storage
        .get_raw(arco_flow::orchestration_manifest_pointer_path())
        .await
        .unwrap();
    let pointer: Value = serde_json::from_slice(&pointer_bytes).unwrap();
    let manifest_path = pointer["manifest_path"].as_str().unwrap().to_string();
    let mut manifest: Value =
        serde_json::from_slice(&storage.get_raw(&manifest_path).await.unwrap()).unwrap();
    manifest["fold_capabilities"]
        .as_array_mut()
        .unwrap()
        .push("future_area.feature.v9".into());
    storage
        .put_raw(
            &manifest_path,
            bytes::Bytes::from(serde_json::to_vec(&manifest).unwrap()),
            arco_core::WritePrecondition::None,
        )
        .await
        .unwrap();

    let compactor = MicroCompactor::new(storage.clone());
    let error = compactor
        .salvage_from_ledger_manifest(ledger_paths)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("future_area.feature.v9"),
        "{error}"
    );
    // Nothing was published: the selected manifest is still the barrier, and
    // controllers fail closed on it too rather than act on a projection.
    let selected: Value = serde_json::from_slice(
        &storage
            .get_raw(arco_flow::orchestration_manifest_pointer_path())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(selected["manifest_path"], pointer["manifest_path"]);
    assert!(compactor.load_state().await.is_err());
    let error = compactor.compact_events(Vec::new()).await.unwrap_err();
    assert!(
        error.to_string().contains("future_area.feature.v9"),
        "{error}"
    );
    assert_eq!(
        storage
            .get_raw(arco_flow::orchestration_manifest_pointer_path())
            .await
            .unwrap()
            .as_ref(),
        pointer_bytes.as_ref()
    );
}

/// Moves a fact of `RUN` to `run`; a completion records `code` as its code
/// version.
fn on_run(mut event: OrchestrationEvent, run: &str, code: &str) -> OrchestrationEvent {
    match &mut event.data {
        OrchestrationEventData::DispatchRequested {
            run_id,
            dispatch_id,
            ..
        } => {
            *dispatch_id = dispatch_id.replacen(RUN, run, 1);
            *run_id = run.into();
        }
        OrchestrationEventData::TaskCompletionRecorded {
            run_id,
            code_version,
            ..
        } => {
            *run_id = run.into();
            *code_version = Some(code.into());
        }
        OrchestrationEventData::TaskStarted { run_id, .. }
        | OrchestrationEventData::TaskOutputVisibilityChanged { run_id, .. } => {
            *run_id = run.into();
        }
        _ => {}
    }
    event.idempotency_key = event.data.idempotency_key();
    event
}

/// Run `run` with one task on `UP`, triggered, planned, dispatched and started
/// from `seq`. A bound run carries the verified-output binding on both its run
/// and plan events, and its task requires a visible output.
fn single_task_run(run: &str, bound: bool, seq: u64) -> Vec<OrchestrationEvent> {
    let plan_id = format!("plan-{run}");
    let mut facts = vec![
        event(
            seq,
            OrchestrationEventData::RunTriggered {
                run_id: run.into(),
                plan_id: plan_id.clone(),
                trigger: TriggerInfo::Manual {
                    user_id: "user".into(),
                },
                root_assets: vec![UP.into()],
                run_key: None,
                labels: HashMap::new(),
                code_version: Some(format!("code-{run}")),
            },
        ),
        event(
            seq + 1,
            OrchestrationEventData::PlanCreated {
                run_id: run.into(),
                plan_id,
                tasks: vec![task(UP, &[], bound)],
            },
        ),
    ];
    if bound {
        for fact in &mut facts {
            fact.fold_capabilities
                .insert(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_string());
        }
    }
    facts.push(on_run(dispatched(seq + 2, UP, 1), run, ""));
    facts.push(on_run(started(seq + 3, UP, 1), run, ""));
    facts
}

/// Facts of a mixed history on `UP`: unbound run `p` materializes at 10,
/// bound run `a` completes at 40 awaiting verification and is verified at 60,
/// and unbound run `b` fails terminally at 50.
struct MixedFacts {
    p_completed: OrchestrationEvent,
    a_completed: OrchestrationEvent,
    a_verified: OrchestrationEvent,
    b_failed: OrchestrationEvent,
}

fn mixed_facts() -> MixedFacts {
    let mut b_failed = on_run(
        completed(50, UP, 1, TaskOutcome::Failed, None, false),
        "b",
        "code-b",
    );
    if let OrchestrationEventData::TaskCompletionRecorded {
        error: Some(error), ..
    } = &mut b_failed.data
    {
        error.retryable = Some(false);
    }
    MixedFacts {
        p_completed: on_run(
            completed(10, UP, 1, TaskOutcome::Succeeded, None, false),
            "p",
            "code-p",
        ),
        a_completed: on_run(
            completed(40, UP, 1, TaskOutcome::Succeeded, None, true),
            "a",
            "code-a",
        ),
        a_verified: on_run(
            visibility(60, UP, 1, OutputVisibilityState::Visible, None),
            "a",
            "",
        ),
        b_failed,
    }
}

fn up_partition(state: &FoldState) -> PartitionStatusRow {
    state
        .partition_status
        .get(&(UP.to_string(), PARTITION.to_string()))
        .cloned()
        .expect("partition row")
}

/// Reapply the pointer-selected batches, including capability-only publications.
async fn replay_partition_history(
    storage: &ScopedStorage,
    compactor: &MicroCompactor,
    after_failure: (&str, &PartitionStatusRow),
) {
    let target = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger = LedgerWriter::new(target.clone());
    let (mut revision, live) = compactor.load_state().await.unwrap();
    let mut history = Vec::new();
    loop {
        let previous = revision.previous_manifest_path.clone();
        history.push(revision);
        let Some(path) = previous else { break };
        revision = serde_json::from_slice(&storage.get_raw(&path).await.unwrap()).unwrap();
    }
    for selected in history.iter().rev() {
        let replay = MicroCompactor::new(target.clone())
            .with_lease_expiry_fold_support(false)
            .with_partition_materialization_order_ready(manifest_supports(
                selected,
                PARTITION_MATERIALIZATION_ORDER_V1,
            ));
        let mut events = Vec::new();
        for fact in &selected.publication_witness.as_ref().unwrap().events {
            events
                .push(serde_json::from_slice(&storage.get_raw(&fact.path).await.unwrap()).unwrap());
        }
        if events.is_empty() {
            replay
                .require_fold_capabilities(&selected.fold_capabilities)
                .await
                .unwrap();
        } else {
            commit(&ledger, &replay, events).await;
        }
        let (manifest, state) = replay.load_state().await.unwrap();
        assert_eq!(manifest.fold_capabilities, selected.fold_capabilities);
        if selected.manifest_id == after_failure.0 {
            assert_eq!(&up_partition(&state), after_failure.1);
        }
    }
    assert_eq!(
        MicroCompactor::new(target)
            .load_state()
            .await
            .unwrap()
            .1
            .partition_status,
        live.partition_status
    );
}

async fn publish_mixed_history_barrier(
    ledger: &LedgerWriter,
    off: &MicroCompactor,
    ready: &MicroCompactor,
    facts: &MixedFacts,
    ready_at_barrier: bool,
) -> (BTreeSet<String>, Vec<SelectedCut>) {
    let mut setup = single_task_run("p", false, 1);
    setup.push(facts.p_completed.clone());
    setup.extend(single_task_run("b", false, 21));
    setup.extend(single_task_run("c", false, 31));
    commit(ledger, ready, setup).await;
    let (legacy, legacy_state) = off.load_state().await.unwrap();
    assert!(legacy.fold_capabilities.is_empty());
    assert!(!legacy.l0_deltas.last().unwrap().task_acceptance_ordered);
    assert_eq!(
        up_partition(&legacy_state).last_materialization_version,
        None
    );

    let error = ready
        .require_fold_capabilities(&BTreeSet::from([
            PARTITION_MATERIALIZATION_ORDER_V1.to_owned()
        ]))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1)
    );
    assert_eq!(
        off.load_state().await.unwrap().0.manifest_id,
        legacy.manifest_id
    );

    let mut cuts = vec![Box::pin(capture_cut(off)).await];
    let publisher = if ready_at_barrier { ready } else { off };
    publisher
        .require_fold_capabilities(&BTreeSet::from([
            DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1.to_owned()
        ]))
        .await
        .unwrap();
    let (barrier, _) = off.load_state().await.unwrap();
    assert_ne!(legacy.manifest_id, barrier.manifest_id);
    assert!(
        barrier
            .publication_witness
            .as_ref()
            .unwrap()
            .events
            .is_empty()
    );
    assert!(manifest_supports(
        &barrier,
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
    ));
    assert_eq!(
        manifest_supports(&barrier, PARTITION_MATERIALIZATION_ORDER_V1),
        ready_at_barrier
    );

    cuts.push(Box::pin(capture_cut(off)).await);
    (barrier.fold_capabilities, cuts)
}

async fn finish_mixed_history(
    ledger: &LedgerWriter,
    compactor: &MicroCompactor,
    facts: &MixedFacts,
    ready_at_barrier: bool,
) {
    commit(ledger, compactor, single_task_run("a", true, 11)).await;
    commit(ledger, compactor, vec![facts.a_completed.clone()]).await;
    commit(ledger, compactor, vec![facts.a_verified.clone()]).await;
    let row = up_partition(&compactor.load_state().await.unwrap().1);
    if ready_at_barrier {
        assert_eq!(row.last_materialization_run_id.as_deref(), Some("a"));
        assert_eq!(
            row.last_materialization_version.as_ref(),
            Some(&facts.a_completed.event_id)
        );
        assert_eq!(
            row.last_materialization_at,
            Some(base_time() + Duration::hours(1))
        );
    } else {
        assert_eq!(row.last_materialization_run_id.as_deref(), Some("p"));
        assert_eq!(row.last_materialization_version, None);
    }
    let c = on_run(
        completed(45, UP, 1, TaskOutcome::Succeeded, None, false),
        "c",
        "code-c",
    );
    commit(ledger, compactor, vec![c.clone()]).await;
    let (manifest, state) = compactor.load_state().await.unwrap();
    assert!(manifest_supports(
        &manifest,
        PARTITION_MATERIALIZATION_ORDER_V1
    ));
    let row = up_partition(&state);
    assert_eq!(row.last_attempt_outcome, Some(TaskOutcome::Failed));
    assert_eq!(row.last_attempt_run_id.as_deref(), Some("b"));
    assert_eq!(row.row_version, facts.b_failed.event_id);
    if ready_at_barrier {
        assert_eq!(row.last_materialization_run_id.as_deref(), Some("c"));
        assert_eq!(
            row.last_materialization_code_version.as_deref(),
            Some("code-c")
        );
        assert_eq!(row.last_materialization_version.as_ref(), Some(&c.event_id));
    } else {
        assert_eq!(row.last_materialization_run_id.as_deref(), Some("p"));
        assert_eq!(
            row.last_materialization_code_version.as_deref(),
            Some("code-p")
        );
        assert_eq!(row.last_materialization_version, None);
    }
}

/// Both histories have P/10 before the verified-output barrier and B/50 before
/// the first bound envelope. The old cut has already lost P's completion ID.
async fn compact_mixed_history(ready_at_barrier: bool) {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let off = MicroCompactor::new(storage.clone())
        .with_lease_expiry_fold_support(false)
        .with_partition_materialization_order_ready(false);
    let ready = off.clone().with_partition_materialization_order_ready(true);
    let facts = mixed_facts();
    let (barrier, mut cuts) = Box::pin(publish_mixed_history_barrier(
        &ledger,
        &off,
        &ready,
        &facts,
        ready_at_barrier,
    ))
    .await;
    commit(&ledger, &off, vec![facts.b_failed.clone()]).await;
    let (cut, state) = off.load_state().await.unwrap();
    assert_eq!(cut.fold_capabilities, barrier);
    assert!(cut.l0_deltas.last().unwrap().task_acceptance_ordered);
    let row = up_partition(&state);
    assert_eq!(row.last_materialization_run_id.as_deref(), Some("p"));
    assert_eq!(
        row.last_materialization_version.as_ref(),
        ready_at_barrier.then_some(&facts.p_completed.event_id)
    );
    assert_eq!(row.last_attempt_run_id.as_deref(), Some("b"));
    assert_eq!(row.row_version, facts.b_failed.event_id);
    cuts.push(Box::pin(capture_cut(&off)).await);
    let after_failure = row;
    if !ready_at_barrier {
        assert!(
            off.require_fold_capabilities(&BTreeSet::from([
                PARTITION_MATERIALIZATION_ORDER_V1.to_owned()
            ]))
            .await
            .is_err()
        );
        assert_eq!(
            off.load_state().await.unwrap().0.manifest_id,
            cut.manifest_id
        );
        ready.compact_events(Vec::new()).await.unwrap();
        let (enabled, state) = off.load_state().await.unwrap();
        assert!(manifest_supports(
            &enabled,
            PARTITION_MATERIALIZATION_ORDER_V1
        ));
        assert_ne!(enabled.manifest_id, cut.manifest_id);
        assert_eq!(up_partition(&state), after_failure);
        cuts.push(Box::pin(capture_cut(&off)).await);
    }

    Box::pin(finish_mixed_history(
        &ledger,
        &off,
        &facts,
        ready_at_barrier,
    ))
    .await;
    cuts.push(Box::pin(capture_cut(&off)).await);
    Box::pin(check_exact_cuts(&cuts, ready_at_barrier)).await;
    Box::pin(replay_partition_history(
        &storage,
        &off,
        (&cut.manifest_id, &after_failure),
    ))
    .await;
    if !ready_at_barrier {
        // An advancing attempt persists the historical bound before replacing row_version.
        let mut later = single_task_run("d", false, 61);
        let failure = event(70, on_run(facts.b_failed.clone(), "d", "code-d").data);
        later.push(failure.clone());
        commit(&ledger, &off, later).await;
        let row = up_partition(&off.load_state().await.unwrap().1);
        assert_eq!(row.row_version, failure.event_id);
        assert_eq!(row.last_materialization_run_id.as_deref(), Some("p"));
        assert_eq!(
            row.last_materialization_version.as_ref(),
            Some(&facts.b_failed.event_id)
        );
    }
}

#[tokio::test]
async fn selected_cut_restores_partition_order_enabled_before_unbound_failure() {
    Box::pin(compact_mixed_history(true)).await;
}

#[tokio::test]
async fn selected_cut_restores_v1_only_failure_before_partition_order_activation() {
    Box::pin(compact_mixed_history(false)).await;
}

struct SelectedCut {
    bytes: Vec<u8>,
    manifest: Value,
    state: FoldState,
}

async fn capture_cut(source: &MicroCompactor) -> SelectedCut {
    let (manifest, state) = source.load_state().await.unwrap();
    SelectedCut {
        bytes: source.export_selected_cut().await.unwrap(),
        manifest: serde_json::to_value(manifest).unwrap(),
        state,
    }
}

async fn check_exact_cuts(cuts: &[SelectedCut], ready_at_barrier: bool) {
    let head = std::slice::from_ref(cuts.last().unwrap());
    for destination_ready in [!ready_at_barrier, ready_at_barrier] {
        // Install the full history on an empty destination, then repeat on a
        // fresh destination by advancing one selected prefix at a time.
        for selected in [head, cuts] {
            let backend = Arc::new(MemoryBackend::new());
            let storage = ScopedStorage::new(backend.clone(), TENANT, WORKSPACE).unwrap();
            let destination = MicroCompactor::new(storage.clone())
                .with_partition_materialization_order_ready(destination_ready);
            let lock_path = arco_flow::orchestration_compaction_lock_path();
            let lock = arco_core::DistributedLock::new(backend, lock_path);
            for cut in selected {
                let before = storage
                    .head_raw(arco_flow::orchestration_manifest_pointer_path())
                    .await
                    .unwrap();
                let guard = lock
                    .acquire(std::time::Duration::from_secs(30), 0)
                    .await
                    .unwrap();
                let result = Box::pin(destination.restore_selected_cut(
                    &cut.bytes,
                    before.as_ref().map(|meta| meta.version.as_str()),
                    guard.fencing_token().sequence(),
                    lock_path,
                ))
                .await;
                guard.release().await.unwrap();
                result.unwrap_or_else(|error| {
                    panic!(
                        "destination_ready={destination_ready}, selected manifest {}: {error}",
                        cut.manifest.get("manifest_id").expect("cut manifest ID")
                    )
                });
                let (manifest, state) = MicroCompactor::new(storage.clone())
                    .load_state()
                    .await
                    .unwrap();
                assert_eq!(serde_json::to_value(manifest).unwrap(), cut.manifest);
                assert_eq!(state, cut.state);
            }
        }
    }
}

#[tokio::test]
async fn marked_setup_activates_partition_order_and_a_later_failure_keeps_verified_output() {
    let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE).unwrap();
    let ledger = LedgerWriter::new(storage.clone());
    let ready = MicroCompactor::new(storage.clone())
        .with_lease_expiry_fold_support(false)
        .with_partition_materialization_order_ready(true);
    let facts = mixed_facts();
    let mut legacy = single_task_run("p", false, 1);
    legacy.push(facts.p_completed);
    legacy.extend(single_task_run("b", false, 21));
    commit(&ledger, &ready, legacy).await;
    commit(&ledger, &ready, single_task_run("a", true, 11)).await;
    let (manifest, _) = ready.load_state().await.unwrap();
    assert!(manifest_supports(
        &manifest,
        PARTITION_MATERIALIZATION_ORDER_V1
    ));
    assert!(manifest_supports(
        &manifest,
        DEPENDENCY_RELEASE_VERIFIED_OUTPUT_V1
    ));
    commit(
        &ledger,
        &ready,
        vec![facts.a_completed.clone(), facts.a_verified],
    )
    .await;
    commit(&ledger, &ready, vec![facts.b_failed.clone()]).await;
    let (manifest, state) = ready.load_state().await.unwrap();
    let row = up_partition(&state);
    assert_eq!(row.last_materialization_run_id.as_deref(), Some("a"));
    assert_eq!(
        row.last_materialization_code_version.as_deref(),
        Some("code-a")
    );
    assert_eq!(
        row.last_materialization_version,
        Some(facts.a_completed.event_id)
    );
    assert_eq!(row.last_attempt_run_id.as_deref(), Some("b"));
    assert_eq!(row.last_attempt_outcome, Some(TaskOutcome::Failed));
    assert_eq!(row.row_version, facts.b_failed.event_id);
    Box::pin(replay_partition_history(
        &storage,
        &ready,
        (&manifest.manifest_id, &row),
    ))
    .await;
}
