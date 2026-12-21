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
    rename_fixture_name_key, rename_fixture_rows,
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
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PACK_INTERVAL: usize = 3;
static REQUESTS: AtomicUsize = AtomicUsize::new(0);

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

fn sample(phase: &str, started: Instant, work: Value) -> Value {
    json!({"phase": phase, "elapsed_ns": started.elapsed().as_nanos(),
           "attempt_end": REQUESTS.load(Ordering::Relaxed), "work": work})
}

pub(super) async fn run(
    storage: ScopedStorage,
    authority: &Authority,
    workspace: &str,
    command: &str,
    count: usize,
    plan: Option<String>,
) -> Result<Value> {
    let (indexed, keep_successor) = match workspace {
        "rename-stock" => (false, false),
        "rename-repin" => (true, false),
        "rename-continuation" => (true, true),
        _ => return Err("dedicated rename fixture scope required".into()),
    };
    if !matches!(count, 6 | 12) {
        return Err("rename work requires 6 or 12 tables".into());
    }

    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver {
            before: |method, host, _, listing, _, _| {
                assert!(
                    host == "127.0.0.1"
                        && listing.is_none()
                        && matches!(method, "GET" | "HEAD" | "PUT")
                );
                REQUESTS.fetch_add(1, Ordering::Relaxed);
            },
            after: |_, _, _, _| {},
        })
        .map_err(|_| "observer already set")?;
    let caller = ControlPlaneScope::workspace_alias("moraine", workspace)?;
    let scope = StateScope::new("moraine", workspace, "catalog");
    let stock = ControlCatalogAuthority::new(storage.clone(), scope.clone())?
        .with_projection_notifier(Arc::new(NoDelivery));
    let store = ControlMvpStateStore::new(storage.clone(), scope)?;
    let context = PointCommitContext::new(storage.clone());

    if command == "rename-verify" {
        let acks: Vec<Ack> = serde_json::from_str(&plan.ok_or("missing acknowledgments")?)?;
        if acks.len() != count {
            return Err("unexpected acknowledgment count".into());
        }
        for (index, ack) in acks.into_iter().enumerate() {
            let target = format!("tables-renamed-{index:04}");
            let request = rename(&caller, index, &target)?;
            let expected = serde_json::to_vec(&ack.response)?;
            if indexed {
                let token = ack.token.ok_or("missing indexed token")?;
                if ack.records.len() != 4 || token.revision() != index as u64 + 1 {
                    return Err("wrong selected revision or record count".into());
                }
                for (key, bytes, _) in ack.records {
                    if authority.get_at(&token, &key).await?.0 != Some(bytes) {
                        return Err("exact indexed record differs from acknowledged record".into());
                    }
                }
                let old = production::key(&rename_fixture_name_key(&format!("tables-{index:04}")));
                if authority.get_at(&token, &old).await?.0.is_some() {
                    return Err("old table name survived in the exact renamed revision".into());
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
    samples.push(sample("setup", start, Value::Null));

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
        let mut receipt = sample("foreground", start, work);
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
            samples.push(sample("pack", start, json!(work)));
        }
    }
    if indexed {
        let start = Instant::now();
        let work = authority.checkpoint().await?;
        samples.push(sample("checkpoint", start, json!(work)));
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
