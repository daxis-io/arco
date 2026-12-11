pub async fn seed_runs(storage: &arco_core::ScopedStorage, run_ids: &[&str]) -> anyhow::Result<()> {
    use arco_flow::orchestration::events::{
        OrchestrationEvent, OrchestrationEventData, TriggerInfo,
    };
    use arco_flow::orchestration::{flow_service::append_events_and_compact, ledger::LedgerWriter};

    arco_flow::orchestration::compactor::MicroCompactor::provision_workspace(storage).await?;
    // Allow tests to submit IDs earlier than wall time without preceding the run.
    let timestamp = chrono::Utc::now() - chrono::Duration::minutes(1);
    let timestamp_ms = u64::try_from(timestamp.timestamp_millis())?;
    let events = run_ids
        .iter()
        .map(|run_id| {
            let mut event = OrchestrationEvent::new(
                storage.tenant_id(),
                storage.workspace_id(),
                OrchestrationEventData::RunTriggered {
                    run_id: (*run_id).into(),
                    plan_id: format!("plan-{run_id}"),
                    trigger: TriggerInfo::Manual {
                        user_id: "trusted-producer".into(),
                    },
                    root_assets: Vec::new(),
                    run_key: None,
                    labels: std::collections::HashMap::new(),
                    code_version: None,
                },
            );
            event.timestamp = timestamp;
            event.event_id =
                ulid::Ulid::from_parts(timestamp_ms, ulid::Ulid::new().random()).to_string();
            event
        })
        .collect();
    append_events_and_compact(&LedgerWriter::new(storage.clone()), None, events).await?;
    Ok(())
}
