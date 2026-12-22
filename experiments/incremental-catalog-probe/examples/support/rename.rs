//! Same-table fixture for stock format-9, indexed repin and indexed continuation.
use super::{commit, production};
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::commit_records::{
    FrozenPointCommit, PointCommitContext, freeze_rename_commit,
};
use arco_catalog::catalog_authority::schema_point_txn::{
    rename_fixture_name_key, rename_fixture_row_key, rename_fixture_rows,
};
use arco_catalog::state_store::{ArcoStateTxn, ControlMvpStateStore, TxnOptions};
use arco_catalog::{
    CatalogProjectionNotifier, ControlCatalogAuthority, ProjectionIntentV1, StateScope,
    WriteOptions,
};
use arco_core::{
    ControlPlaneScope, ScopedStorage,
    storage::{WritePrecondition, WriteResult},
};
use arco_incremental_catalog_probe::{Authority, Token};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PACK_INTERVAL: usize = 3;

#[derive(Default, Serialize)]
pub(super) struct Measurement {
    pub(super) attempt_end: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) object_bytes_submitted: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) object_bytes_read: Option<usize>,
}

struct NoDelivery;

impl CatalogProjectionNotifier for NoDelivery {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Ack {
    response: Value,
    token: Option<Token>,
    records: Vec<(String, Vec<u8>, Option<i64>)>,
}

fn rename(caller: &ControlPlaneScope, index: usize, target: &str) -> Result<FrozenPointCommit> {
    Ok(freeze_rename_commit(
        "parent",
        "existing_000000",
        &format!("tables-{index:04}"),
        target,
        1_795_000_000_000 + i64::try_from(index)?,
        WriteOptions::with_idempotency(format!("rename-{index:04}"))
            .with_caller(CatalogCaller::new("alice", caller.clone(), None)),
    )?)
}

pub(super) struct Instrumentation {
    pub(super) measure: fn() -> Measurement,
    pub(super) warm_read: bool,
}

fn sample(phase: &str, started: Instant, work: Value, measure: fn() -> Measurement) -> Value {
    let elapsed_ns = started.elapsed().as_nanos();
    let measurement = measure();
    let mut result = json!({"phase": phase, "elapsed_ns": elapsed_ns,
                            "attempt_end": measurement.attempt_end, "work": work});
    if let Some(bytes) = measurement.object_bytes_submitted {
        result["object_bytes_submitted"] = json!(bytes);
    }
    if let Some(bytes) = measurement.object_bytes_read {
        result["object_bytes_read"] = json!(bytes);
    }
    result
}

pub(super) async fn run(
    storage: ScopedStorage,
    authority: &Authority,
    command: &str,
    arm: &str,
    count: usize,
    plan: Option<&str>,
    instrumentation: Instrumentation,
) -> Result<Value> {
    let measure = instrumentation.measure;
    let workspace = storage.workspace_id();
    if workspace != "rename-fixture" {
        return Err("dedicated rename fixture scope required".into());
    }
    let (indexed, keep_successor) = match arm {
        "stock" => (false, false),
        "repin" => (true, false),
        "continuation" => (true, true),
        _ => return Err("unsupported rename arm".into()),
    };
    if !matches!(count, 6 | 12) {
        return Err("rename work requires 6 or 12 tables".into());
    }

    let caller = ControlPlaneScope::workspace_alias(storage.tenant_id(), workspace)?;
    let scope = StateScope::from_authority_scope(storage.scope(), "catalog")?;
    let stock = ControlCatalogAuthority::new(storage.clone(), scope.clone())?
        .with_projection_notifier(Arc::new(NoDelivery));
    let store = ControlMvpStateStore::new(storage.clone(), scope.clone())?;
    let context = PointCommitContext::new(storage.clone());

    if command == "rename-verify" {
        let input = std::fs::File::open(plan.ok_or("missing acknowledgment file")?)?;
        let acks: Vec<Ack> = serde_json::from_reader(std::io::BufReader::new(input))?;
        if acks.len() != count {
            return Err("unexpected acknowledgment count".into());
        }
        let final_token = acks.last().and_then(|ack| ack.token.clone());
        if indexed && Some(authority.capture_current().await?.token()) != final_token.as_ref() {
            return Err("current indexed HEAD differs from the final acknowledged revision".into());
        }
        for (index, ack) in acks.into_iter().enumerate() {
            let target = format!("tables-renamed-{index:04}");
            let request = rename(&caller, index, &target)?;
            let expected = serde_json::to_vec(&ack.response)?;
            if indexed {
                let token = ack.token.ok_or("missing indexed token")?;
                let table_id = format!("table-{index:04}");
                let old = format!("tables-{index:04}");
                let records = ack
                    .records
                    .into_iter()
                    .map(|(key, bytes, _)| (key, bytes))
                    .collect::<std::collections::BTreeMap<_, _>>();
                let row_key = production::key(&rename_fixture_row_key(&table_id));
                let new_key = production::key(&rename_fixture_name_key(&target));
                let receipt_key = production::key(request.receipt_key());
                let intent_key = format!("outbox/{}", request.intent_id());
                if records.len() != 4 || token.revision() != index as u64 + 1 {
                    return Err("wrong selected revision or record count".into());
                }
                for key in [&row_key, &new_key, &receipt_key, &intent_key] {
                    let bytes = records
                        .get(key)
                        .ok_or("missing rename record at expected key")?;
                    if authority.get_at(&token, key).await?.0.as_ref() != Some(bytes) {
                        return Err("exact indexed record differs from acknowledged record".into());
                    }
                }
                let row = records.get(&row_key).ok_or("missing table row")?;
                let intent: ProjectionIntentV1 =
                    serde_json::from_slice(records.get(&intent_key).ok_or("missing intent")?)?;
                if serde_json::from_slice::<Value>(row)? != ack.response["value"]
                    || intent.intent_id() != request.intent_id()
                    || intent.source_logical_sequence() != token.revision()
                    || intent.source_authority_manifest_id() != token.logical_id()
                    || intent.source_scope() != &scope
                {
                    return Err(
                        "indexed table row or projection intent differs from its source".into(),
                    );
                }
                let old_key = production::key(&rename_fixture_name_key(&old));
                let final_token = final_token.as_ref().ok_or("missing final indexed token")?;
                for revision in [&token, final_token] {
                    if authority.get_at(revision, &old_key).await?.0.is_some()
                        || authority.get_at(revision, &new_key).await?.0.as_deref()
                            != Some(table_id.as_bytes())
                    {
                        return Err(
                            "indexed name mapping differs from the acknowledged rename".into()
                        );
                    }
                }
                let measured = commit::execute_cached(authority, &context, &request).await?;
                if !measured.duplicate
                    || serde_json::from_slice::<Value>(&measured.response)? != ack.response
                    || measured.token != token
                {
                    return Err("indexed replay differs from acknowledgment".into());
                }
            } else {
                request
                    .verify_stock(&store, index as u64 + 2, &expected)
                    .await?;
                if serde_json::from_slice::<Value>(&request.execute_stock(&stock).await?)?
                    != ack.response
                {
                    return Err("stock replay differs from acknowledgment".into());
                }
                let old = format!("tables-{index:04}");
                let table_id = format!("table-{index:04}");
                if stock
                    .get_table("parent", "existing_000000", &old)
                    .await?
                    .is_some()
                    || stock
                        .get_table("parent", "existing_000000", &target)
                        .await?
                        .is_none_or(|table| table.id != table_id)
                {
                    return Err(
                        "final stock name mapping differs from the acknowledged rename".into(),
                    );
                }
            }
        }
        return Ok(json!({"verified": count}));
    }

    let mut samples = Vec::new();
    let start = Instant::now();
    let marker = FormatCapabilityMarkerV1::new(
        storage.scope(),
        MarkerAttestation {
            attested_by: "fixture".into(),
            drain_attestation: "fixture-only".into(),
            attested_at_ms: 1,
        },
    )?;
    let WriteResult::Success { .. } = storage
        .put_raw(
            FORMAT_MARKER_PATH,
            serde_json::to_vec(&marker)?.into(),
            WritePrecondition::DoesNotExist,
        )
        .await?
    else {
        return Err("fixture already activated".into());
    };
    let rows = rename_fixture_rows(count)?;
    let initial_token = if indexed {
        Some(
            authority
                .initialize_rows_fixture(production::rows(&rows))
                .await?,
        )
    } else {
        let mut txn = store.begin_control_txn(TxnOptions::default()).await?;
        for (key, row) in rows {
            txn.put(&key, row).await?;
        }
        txn.commit().await?;
        None
    };
    samples.push(sample("setup", start, Value::Null, measure));
    if instrumentation.warm_read {
        let start = Instant::now();
        storage.get_raw(FORMAT_MARKER_PATH).await?;
        samples.push(sample("warm-up", start, Value::Null, measure));
    }

    let mut acks = Vec::new();
    let mut next = None;
    let burst_started = Instant::now();
    for index in 0..count {
        let start = Instant::now();
        let target = format!("tables-renamed-{index:04}");
        let request = rename(&caller, index, &target)?;
        let (ack, work) = if indexed {
            let offered_successor = next.is_some();
            let mut pending = match next.take() {
                Some(successor) => {
                    commit::prepare_successor(authority, &context, &request, successor).await?
                }
                None => commit::prepare_cached(authority, &context, &request).await?,
            };
            let records = std::mem::take(&mut pending.records);
            let (outcome, successor) = pending.publish_successor().await?;
            if outcome.duplicate || outcome.token.revision() != index as u64 + 1 {
                return Err("unexpected indexed commit outcome".into());
            }
            next = keep_successor.then_some(successor);
            (
                Ack {
                    response: serde_json::from_slice(&outcome.response)?,
                    token: Some(outcome.token),
                    records,
                },
                json!({"offered_successor": offered_successor, "storage": outcome.work}),
            )
        } else {
            let response = request.execute_stock(&stock).await?;
            (
                Ack {
                    response: serde_json::from_slice(&response)?,
                    token: None,
                    records: Vec::new(),
                },
                Value::Null,
            )
        };
        let mut receipt = sample("foreground", start, work, measure);
        receipt["ack_from_burst_ns"] = json!(burst_started.elapsed().as_nanos());
        samples.push(receipt);
        if ack.response["value"]["name"] != target
            || ack.response["value"]["id"] != format!("table-{index:04}")
        {
            return Err("rename changed stable table identity or returned the wrong name".into());
        }
        acks.push(ack);

        if indexed && (index + 1) % PACK_INTERVAL == 0 {
            let start = Instant::now();
            let (work, successor) = authority.pack_with_checkpoint_successor().await?;
            next = successor.filter(|_| keep_successor);
            samples.push(sample("pack", start, json!(work), measure));
        }
    }
    if indexed {
        let start = Instant::now();
        let work = authority.checkpoint().await?;
        samples.push(sample("checkpoint", start, json!(work), measure));
        // Retained absence must distinguish the rename from both previous and later revisions.
        let initial_token = initial_token.ok_or("missing indexed seed token")?;
        for index in [0, count - 1] {
            let old = production::key(&rename_fixture_name_key(&format!("tables-{index:04}")));
            let new = production::key(&rename_fixture_name_key(&format!(
                "tables-renamed-{index:04}"
            )));
            if authority.get_at(&initial_token, &old).await?.0.as_deref()
                != Some(format!("table-{index:04}").as_bytes())
                || authority.get_at(&initial_token, &new).await?.0.is_some()
            {
                return Err("retained seed state changed after maintenance".into());
            }
        }
    }
    Ok(json!({"acks": acks, "samples": samples}))
}
