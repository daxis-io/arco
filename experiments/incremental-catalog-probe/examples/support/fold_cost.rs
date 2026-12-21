//! Matched loopback workload using the production schema interpreter in both arms.
use super::{commit, production};
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::authz::formats::{
    FORMAT_MARKER_PATH, FormatCapabilityMarkerV1, MarkerAttestation,
};
use arco_catalog::catalog_authority::commit_records::{
    FrozenSchemaCommit, SchemaCommitContext, freeze_schema_commit,
};
use arco_catalog::catalog_authority::schema_point_txn::schema_fixture_rows;
use arco_catalog::state_store::{ArcoStateTxn, ControlMvpStateStore, TxnOptions};
use arco_catalog::{
    CatalogProjectionNotifier, ControlCatalogAuthority, DurableAuthorityBinding,
    DurableMaintenanceWorker, ProjectionIntentV1, StateScope, WriteOptions,
};
use arco_core::storage::{WritePrecondition, WriteResult};
use arco_core::{ControlPlaneScope, ScopedStorage};
use arco_incremental_catalog_probe::{Authority, Error, Token};
use arco_indexed_state::{FoldIntent, Refusal};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const COUNT: usize = 16;
static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

struct NoDelivery;
impl CatalogProjectionNotifier for NoDelivery {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

fn before(method: &str, host: &str, _path: &str, listing: Option<&str>, _: bool, _: bool) {
    assert!(host == "127.0.0.1" && matches!(method, "GET" | "HEAD" | "PUT"));
    if let Some(prefix) = listing {
        assert_eq!(method, "GET");
        assert!(
            prefix
                .starts_with("tenant=moraine/workspace=fold-index/experiments/indexed-journal-v3")
        );
    }
    ATTEMPTS.fetch_add(1, Ordering::Relaxed);
}

fn sample(phase: &str, elapsed: Duration, result: Value) -> Value {
    json!({"phase":phase,"elapsed_ns":elapsed.as_nanos(),"attempt_end":ATTEMPTS.load(Ordering::Relaxed),"result":result})
}

fn schema(
    scope: &ControlPlaneScope,
    index: usize,
    principal: &str,
    changed: bool,
) -> Result<FrozenSchemaCommit> {
    let name = format!("n{index:02}");
    let id = format!("schema-{index:02}");
    let mut command = production::command(&name, None);
    command.id = &id;
    command.occurred_at_ms = 1_795_000_000_000 + i64::try_from(index)?;
    if changed {
        command.description = Some("different input on the original key".into());
    }
    Ok(freeze_schema_commit(
        command,
        WriteOptions::with_idempotency(&name).with_caller(CatalogCaller::new(
            principal,
            scope.clone(),
            None,
        )),
    )?)
}

pub(super) async fn run(
    storage: ScopedStorage,
    workspace: &str,
    command: &str,
    plan: Option<String>,
) -> Result<Value> {
    let source = option_env!("ARCO_FOLD_BUILD_SHA").ok_or("fold-cost source pin required")?;
    let inline = match workspace {
        "fold-index" => true,
        "fold-stock" => false,
        _ => return Err("dedicated fold-cost fixture scope required".into()),
    };
    object_store::QUALIFICATION_HTTP_OBSERVER
        .set(object_store::QualificationHttpObserver {
            before,
            after: |_, _, _, _| {},
        })
        .map_err(|_| "observer already set")?;
    let caller = ControlPlaneScope::workspace_alias("moraine", workspace)?;
    let scope = StateScope::new("moraine", workspace, "catalog");
    let stock = ControlCatalogAuthority::new(storage.clone(), scope.clone())?
        .with_projection_notifier(Arc::new(NoDelivery));
    let store = ControlMvpStateStore::new(storage.clone(), scope.clone())?;
    let indexed = Authority::new(storage.clone());
    let context = SchemaCommitContext::new(storage.clone());
    let mut samples = Vec::new();
    if command == "fold-lose" {
        assert!(inline);
        let request = schema(&caller, COUNT, "alice", false)?;
        let start = Instant::now();
        let pending = commit::prepare_cached(&indexed, &context, &request).await?;
        let expected = json!({
            "records": pending.records,
            "response": serde_json::from_slice::<Value>(&pending.response)?,
        });
        assert!(matches!(pending.publish().await, Err(Error::Ambiguous)));
        samples.push(sample("lost-cas", start.elapsed(), expected));
    } else if command == "fold-reopen" {
        assert!(inline);
        let plan: Value = serde_json::from_str(&plan.ok_or("missing recovery plan")?)?;
        let expected: Token = serde_json::from_value(plan["token"].clone())?;
        let request = schema(&caller, COUNT, "alice", false)?;
        let start = Instant::now();
        let (version, packs) = indexed.selected_pack_paths().await?;
        let replay = commit::execute_cached(&indexed, &context, &request).await?;
        assert!(replay.duplicate && replay.token == expected);
        assert_eq!(
            serde_json::from_slice::<Value>(&replay.response)?,
            plan["response"]
        );
        let rows: Vec<(String, Vec<u8>, Option<i64>)> =
            serde_json::from_value(plan["records"].clone())?;
        assert_eq!(rows.len(), 4);
        let keys: Vec<_> = rows.iter().map(|(key, _, _)| key.as_str()).collect();
        let (values, _) = indexed.get_many_at(&expected, &keys).await?;
        assert_eq!(
            values,
            rows.iter()
                .map(|(_, value, _)| Some(value.clone()))
                .collect::<Vec<_>>()
        );
        samples.push(sample(
            "reopened-receipt",
            start.elapsed(),
            json!({
                "adapter_version": serde_json::from_str::<Value>(&version)?,
                "packs": packs,
                "token": replay.token,
                "exact_records": keys.len(),
            }),
        ));

        let start = Instant::now();
        let pins = [serde_json::from_value(plan["historical_pin"].clone())?];
        let refused = indexed
            .plan_fold_retention(&pins, &[FoldIntent::begin()])
            .await;
        assert_eq!(refused.refusal, Some(Refusal::FoldInFlight));
        assert!(refused.reclaimable.is_empty());
        let advisory = indexed.plan_fold_retention(&pins, &[]).await;
        let refusal = match advisory.refusal {
            None => None,
            // A checkpoint can move reachable pages out of this pack-only planner's inventory.
            Some(Refusal::InventoryIncomplete) => {
                assert!(advisory.reclaimable.is_empty());
                Some("InventoryIncomplete")
            }
            other => return Err(format!("unexpected advisory refusal: {other:?}").into()),
        };
        samples.push(sample(
            "fixture-retention",
            start.elapsed(),
            json!({
                "open_fixture_intent_refusal": "FoldInFlight",
                "refusal": refusal,
                "reclaimable_advisory": advisory.reclaimable,
                "unverified": advisory.unverified,
                "protected_keys": advisory.protected.keys().collect::<Vec<_>>(),
            }),
        ));
    } else if command == "fold-run" {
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
        let fixture = schema_fixture_rows(100)?;
        let seed_generator_input_sha256 = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&fixture.iter().collect::<Vec<_>>())?)
        );
        if inline {
            indexed
                .initialize_rows_fixture(production::rows(&fixture))
                .await?;
        } else {
            let mut txn = store.begin_control_txn(TxnOptions::default()).await?;
            for (key, row) in fixture {
                txn.put(&key, row).await?;
            }
            txn.commit().await?;
        }
        samples.push(sample(
            "activation",
            start.elapsed(),
            json!({"seed_schemas": 100, "seed_generator_input_sha256": seed_generator_input_sha256}),
        ));
        let mut next = None;
        for index in 0..COUNT {
            let start = Instant::now();
            let request = schema(&caller, index, "alice", false)?;
            let (elapsed, result) = if inline {
                let offered_successor = next.is_some();
                let mut pending = match next.take() {
                    Some(previous) => {
                        commit::prepare_successor(&indexed, &context, &request, previous).await?
                    }
                    None => commit::prepare_cached(&indexed, &context, &request).await?,
                };
                let records = if index < 2 {
                    std::mem::take(&mut pending.records)
                } else {
                    Vec::new()
                };
                let (outcome, successor) = pending.publish_successor().await?;
                let elapsed = start.elapsed();
                let path = match (offered_successor, outcome.work.head_reads) {
                    (true, 0) => "indexed-successor",
                    (true, _) => "indexed-successor-fallback",
                    (false, _) if index == 0 => "indexed-first-pin",
                    (false, _) => "indexed-repin",
                };
                next = Some(successor);
                assert!(!outcome.duplicate && outcome.token.revision() == index as u64 + 1);
                (
                    elapsed,
                    json!({"path":path,"response": serde_json::from_slice::<Value>(&outcome.response)?, "token":outcome.token,"work":outcome.work,"records":records}),
                )
            } else {
                let response = request.execute_stock(&stock).await?;
                (
                    start.elapsed(),
                    json!({"path":if index == 0 {"stock-first-pin"} else {"stock-repin"},"response":serde_json::from_slice::<Value>(&response)?}),
                )
            };
            samples.push(sample("foreground", elapsed, result));
            if inline && index % 2 == 1 {
                if (9..=13).contains(&index) {
                    let start = Instant::now();
                    let work = indexed.consolidate().await?;
                    samples.push(sample("consolidation", start.elapsed(), json!(work)));
                }
                if index == 15 {
                    let start = Instant::now();
                    let work = indexed.checkpoint().await?;
                    samples.push(sample("checkpoint", start.elapsed(), json!(work)));
                }
                let start = Instant::now();
                let work = indexed.pack().await?;
                samples.push(sample("pack", start.elapsed(), json!(work)));
                next = None;
            }
        }
        if inline {
            let start = Instant::now();
            let work = indexed.checkpoint().await?;
            samples.push(sample("terminal-checkpoint", start.elapsed(), json!(work)));
        } else {
            let start = Instant::now();
            let worker = DurableMaintenanceWorker::new(
                storage,
                scope,
                DurableAuthorityBinding::new([17; 32]),
            )?;
            let outcome = worker
                .consolidate_fixture()
                .await?
                .ok_or("stock maintenance intent missing")?;
            assert_eq!(outcome.source_token().logical_sequence(), 17);
            assert_eq!(outcome.selected_token().logical_sequence(), 17);
            samples.push(sample(
                "stock-consolidation",
                start.elapsed(),
                json!({
                    "logical_sequence": 17, "layout_generation": outcome.layout_generation(),
                }),
            ));
        }
    } else {
        let plan: [Value; 2] = serde_json::from_str(&plan.ok_or("missing exact read plan")?)?;
        for (index, ack) in plan.into_iter().enumerate() {
            let request = schema(&caller, index, "alice", false)?;
            let token: Option<Token> = inline
                .then(|| serde_json::from_value(ack["token"].clone()))
                .transpose()?;
            let start = Instant::now();
            if let Some(token) = &token {
                let rows: Vec<(String, Vec<u8>, Option<i64>)> =
                    serde_json::from_value(ack["records"].clone())?;
                assert_eq!(rows.len(), 4);
                for (key, expected, _) in rows {
                    assert_eq!(indexed.get_at(token, &key).await?.0, Some(expected));
                }
            } else {
                request
                    .verify_stock(
                        &store,
                        index as u64 + 2,
                        &serde_json::to_vec(&ack["response"])?,
                    )
                    .await?;
            }
            samples.push(sample("exact-read", start.elapsed(), json!(index)));
            let start = Instant::now();
            let response = if let Some(token) = token {
                let replay = commit::execute_cached(&indexed, &context, &request).await?;
                assert!(replay.duplicate && replay.token == token);
                replay.response
            } else {
                request.execute_stock(&stock).await?
            };
            let elapsed = start.elapsed();
            assert_eq!(serde_json::from_slice::<Value>(&response)?, ack["response"]);
            samples.push(sample("replay", elapsed, json!(index)));
        }
        for (phase, principal, changed) in [
            ("changed-digest", "alice", true),
            ("changed-caller", "bob", false),
        ] {
            let request = schema(&caller, 0, principal, changed)?;
            let start = Instant::now();
            let error = if inline {
                commit::execute_cached(&indexed, &context, &request)
                    .await
                    .err()
            } else {
                request.execute_stock(&stock).await.err()
            };
            assert!(
                matches!(error, Some(arco_catalog::CatalogError::PreconditionFailed { message })
                if message == "idempotency key was already used for a different catalog request")
            );
            samples.push(sample(phase, start.elapsed(), json!(true)));
        }
    }
    Ok(json!({"source_sha":source,"samples":samples}))
}
