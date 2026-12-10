//! Compatibility with a plan serialized by the base revision.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arco_core::{MemoryBackend, ScopedStorage, WritePrecondition};
use arco_flow::orchestration::accepted_plan::{AcceptedRunPlan, load_accepted_run_plan};
use arco_flow::orchestration::events::{
    OrchestrationEvent, OrchestrationEventData, TaskDef, TriggerInfo,
};
use bytes::Bytes;
use chrono::{TimeZone, Utc};
use sha2::{Digest, Sha256};

#[tokio::test]
async fn base_accepted_plan_bytes_load_with_required_output() {
    // These types and the canonical serializer are unchanged from base 8c1a7f9e.
    let timestamp = Utc.with_ymd_and_hms(2025, 1, 15, 10, 0, 0).unwrap();
    let task = TaskDef {
        key: "analytics.users".into(),
        depends_on: vec![],
        asset_key: Some("analytics.users".into()),
        partition_key: None,
        max_attempts: 3,
        heartbeat_timeout_sec: 300,
        requires_visible_output: true,
    };
    let run_data = OrchestrationEventData::RunTriggered {
        run_id: "run_legacy".into(),
        plan_id: "plan_legacy".into(),
        trigger: TriggerInfo::Manual {
            user_id: "user".into(),
        },
        root_assets: vec!["analytics.users".into()],
        run_key: Some("legacy-key".into()),
        labels: HashMap::new(),
        code_version: Some("base-v1".into()),
    };
    let plan_data = OrchestrationEventData::PlanCreated {
        run_id: "run_legacy".into(),
        plan_id: "plan_legacy".into(),
        tasks: vec![task],
    };
    let mut run =
        OrchestrationEvent::new_with_timestamp("tenant", "workspace", run_data, timestamp);
    run.event_id = "01JHK3J6000000000000000001".into();
    let mut plan =
        OrchestrationEvent::new_with_timestamp("tenant", "workspace", plan_data, timestamp);
    plan.event_id = "01JHK3J6000000000000000002".into();
    let original = AcceptedRunPlan {
        version: 1,
        manifest: None,
        native_delta: None,
        events: vec![run, plan],
        task_payloads: BTreeMap::from([(
            "analytics.users".into(),
            serde_json::json!({"asset": {"key": {"namespace": "analytics", "name": "users"}, "id": "legacy-asset"}}),
        )]),
    };
    let fixture = include_bytes!("fixtures/accepted_plan_base_v1.json");
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&original)
            .unwrap()
            .as_slice(),
        fixture.as_slice()
    );

    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
    storage
        .put_raw(
            "accepted_plans/plan_legacy.json",
            Bytes::from_static(fixture),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let sha = hex::encode(Sha256::digest(fixture));
    let loaded = load_accepted_run_plan(&storage, "run_legacy", "plan_legacy", &sha)
        .await
        .unwrap();
    let OrchestrationEventData::PlanCreated { tasks, .. } = &loaded.events[1].data else {
        panic!("missing plan")
    };
    assert!(tasks[0].requires_visible_output);
    assert_eq!(
        arco_core::canonical_json::to_canonical_bytes(&loaded)
            .unwrap()
            .as_slice(),
        fixture.as_slice()
    );
}

#[tokio::test]
async fn base_pilot_plan_preserves_explicit_and_absent_output_requirements() {
    let fixture = include_bytes!("fixtures/accepted_plan_base_pilot_v1.json");
    let raw: serde_json::Value = serde_json::from_slice(fixture).unwrap();
    let tasks = raw["events"][1]["data"]["tasks"].as_array().unwrap();
    assert_eq!(tasks[0]["requires_visible_output"], false);
    assert!(tasks[1].get("requires_visible_output").is_none());
    let storage =
        ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap();
    storage
        .put_raw(
            "accepted_plans/plan_legacy.json",
            Bytes::from_static(fixture),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let sha = hex::encode(Sha256::digest(fixture));
    let loaded = load_accepted_run_plan(&storage, "run_legacy", "plan_legacy", &sha)
        .await
        .unwrap();
    let OrchestrationEventData::PlanCreated { tasks, .. } = &loaded.events[1].data else {
        panic!("missing plan")
    };
    assert_eq!(tasks.len(), 2);
    assert!(tasks.iter().all(|task| !task.requires_visible_output));
}
