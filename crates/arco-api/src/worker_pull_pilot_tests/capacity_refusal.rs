use std::collections::BTreeMap;

use arco_flow::orchestration::{
    accepted_plan::load_accepted_run_plan,
    compactor::{FoldState, MicroCompactor},
    events::OrchestrationEventData,
    run_key::get_reservation,
};
use tokio::{sync::oneshot, task::JoinHandle, time::timeout};

use super::{
    Bytes, Duration, Fixture, MANIFESTS, Method, PREFIX, PointerFaultBackend, RUNS, Router,
    RunKeyReservation, StatusCode, TENANT, Value, WORKSPACE, call, claim, json, jwt, manifest,
    orchestration_compaction_lock_path, orchestration_manifest_pointer_path, reservation_path,
    submit,
};

const CAP: usize = 128;
const WAIT: Duration = Duration::from_secs(15);
const SEED: &str = "capacity-seed";
const CLAIM: &str = "capacity-seed-claim";
const WINNER: &str = "capacity-winner";
const LOSER: &str = "capacity-loser";

pub(super) struct ReservationPause {
    path: String,
    reached: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

impl PointerFaultBackend {
    pub(super) async fn pause_after_reservation(&self, path: &str) -> arco_core::Result<()> {
        let pause = {
            let mut armed = self.pause_reservation.lock().unwrap();
            armed
                .as_ref()
                .is_some_and(|pause| pause.path == path)
                .then(|| armed.take().unwrap())
        };
        if let Some(pause) = pause {
            let _ = pause.reached.send(());
            timeout(WAIT, pause.resume)
                .await
                .map_err(|_| arco_core::Error::storage("reservation pause timed out"))?
                .map_err(|_| arco_core::Error::storage("reservation pause dropped"))?;
        }
        Ok(())
    }
}

struct PausedSubmission {
    reply: JoinHandle<(StatusCode, Value)>,
    resume: oneshot::Sender<()>,
}

impl PausedSubmission {
    async fn start(fixture: &Fixture, router: &Router, user: &str, key: &'static str) -> Self {
        let (reached, at_reservation) = oneshot::channel();
        let (resume, wait_for_resume) = oneshot::channel();
        let pause = ReservationPause {
            path: format!(
                "{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/{}",
                reservation_path(key)
            ),
            reached,
            resume: wait_for_resume,
        };
        assert!(
            fixture
                .backend
                .pause_reservation
                .lock()
                .unwrap()
                .replace(pause)
                .is_none()
        );

        let router = router.clone();
        let user = user.to_owned();
        let mut reply = tokio::spawn(async move { keyed_post(&router, &user, key).await });
        // Returning the successful PUT reply lets this request reach the Flow fence.
        tokio::select! {
            reached = timeout(WAIT, at_reservation) => {
                reached.expect("request must reach reservation PUT").unwrap();
            }
            result = &mut reply => panic!("{key} replied before reaching its reservation: {result:?}"),
        }
        Self { reply, resume }
    }

    async fn finish(self) -> (StatusCode, Value) {
        self.resume.send(()).unwrap();
        timeout(WAIT, self.reply).await.unwrap().unwrap()
    }
}

type Versions = BTreeMap<String, String>;

#[derive(Debug, Default, PartialEq, Eq)]
struct Inventory {
    flow: Versions,
    keys: Versions,
    plans: Versions,
}

impl Inventory {
    async fn read(fixture: &Fixture) -> Self {
        let mut inventory = Self::default();
        for object in fixture.storage().list_meta("").await.unwrap() {
            let path = object.path.as_str();
            let versions = if path.starts_with("run_keys/") {
                &mut inventory.keys
            } else if path.starts_with("accepted_plans/") {
                &mut inventory.plans
            } else {
                // Acquiring and releasing the generic compaction lock may change its version.
                if path == orchestration_compaction_lock_path() {
                    continue;
                }
                &mut inventory.flow
            };
            versions.insert(path.to_owned(), object.version);
        }
        inventory
    }

    fn assert_staged_since(&self, before: &Self, staged: &[&RunKeyReservation]) {
        assert_new_objects(
            &before.keys,
            &self.keys,
            staged.iter().map(|r| reservation_path(&r.run_key)),
        );
        assert_new_objects(
            &before.plans,
            &self.plans,
            staged
                .iter()
                .map(|r| format!("accepted_plans/{}.json", r.plan_id)),
        );
    }
}

fn assert_new_objects(before: &Versions, after: &Versions, paths: impl Iterator<Item = String>) {
    let expected: Vec<_> = paths.collect();
    assert_eq!(after.len(), before.len() + expected.len());
    for (path, version) in before {
        assert_eq!(after.get(path), Some(version), "{path}");
    }
    for path in expected {
        assert!(
            !before.contains_key(&path) && after.contains_key(&path),
            "{path}"
        );
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Selection {
    pointer: Bytes,
    authority: Value,
    fold: FoldState,
}

impl Selection {
    async fn read(fixture: &Fixture) -> Self {
        let storage = fixture.storage();
        let pointer = storage
            .get_raw(orchestration_manifest_pointer_path())
            .await
            .unwrap();
        let (manifest, fold) = MicroCompactor::new(storage).load_state().await.unwrap();
        Self {
            pointer,
            authority: serde_json::to_value(manifest).unwrap()["worker_pull"].clone(),
            fold,
        }
    }

    fn assert_binding(&self, reservation: &RunKeyReservation, tasks: usize) {
        let run_id = reservation.run_id.as_str();
        let binding = &self.authority["accepted_runs"][run_id];
        assert_eq!(binding["key"], format!("run:{}", reservation.run_key));
        assert_eq!(binding["plan_id"], reservation.plan_id);
        assert_eq!(binding["sha256"], json!(reservation.accepted_plan_sha256));
        assert_eq!(binding["tasks"], tasks);
        let row = &self.fold.runs[run_id];
        assert_eq!(row.plan_id, reservation.plan_id);
        assert_eq!(row.run_key.as_deref(), Some(reservation.run_key.as_str()));
    }

    fn assert_unselected(&self, reservation: &RunKeyReservation) {
        let id = &reservation.run_id;
        assert!(self.authority["accepted_runs"].get(id.as_str()).is_none());
        assert!(!self.fold.runs.contains_key(id));
        assert!(
            !self
                .fold
                .idempotency_keys
                .contains_key(&format!("run:{}", reservation.run_key))
        );
        assert!(self.fold.tasks.keys().all(|(run, _)| run != id));
        assert!(
            self.fold
                .dispatch_outbox
                .values()
                .all(|row| &row.run_id != id)
        );
    }
}

async fn seed_workspace(router: &Router, user: &str, count: usize) -> String {
    // One HTTP run with independent compute-only assets fills the budget in one admission.
    let mut deployed = manifest();
    let prototype = deployed["assets"][0].clone();
    let mut assets = vec![prototype.clone()];
    let mut selection = vec!["proof/alpha".to_owned()];
    for slot in 2..=count {
        let name = format!("task_{slot}");
        let mut asset = prototype.clone();
        asset["key"]["name"] = json!(name);
        asset["id"] = json!(format!("00000000-0000-4000-8000-{slot:012}"));
        assets.push(asset);
        selection.push(format!("proof/{name}"));
    }
    deployed["assets"] = json!(assets);
    let (status, body) = call(router, Method::POST, MANIFESTS, user, None, deployed).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let selection: Vec<_> = selection.iter().map(String::as_str).collect();
    let seed_id = submit(router, user, SEED, &selection).await;
    let grant = claim(router, CLAIM).await;
    assert_eq!(grant["grant"]["envelope"]["runId"], seed_id);
    seed_id
}

async fn frozen_binding(fixture: &Fixture, key: &str, task_count: usize) -> RunKeyReservation {
    let storage = fixture.storage();
    let reservation = get_reservation(&storage, key).await.unwrap().unwrap();
    assert_eq!(reservation.run_key, key);
    assert!(
        reservation
            .request_fingerprint
            .as_ref()
            .is_some_and(|fp| !fp.is_empty())
    );
    let plan = load_accepted_run_plan(
        &storage,
        &reservation.run_id,
        &reservation.plan_id,
        reservation.accepted_plan_sha256.as_deref().unwrap(),
    )
    .await
    .unwrap();
    let [trigger, planned] = plan.events.as_slice() else {
        panic!("expected trigger and plan events");
    };
    assert_eq!(trigger.event_id, reservation.event_id);
    assert_eq!(Some(&planned.event_id), reservation.plan_event_id.as_ref());
    assert_eq!(trigger.timestamp, reservation.created_at);
    assert_eq!(planned.timestamp, reservation.created_at);
    assert!(
        matches!(&trigger.data, OrchestrationEventData::RunTriggered { run_key, .. } if run_key.as_deref() == Some(key))
    );
    assert!(
        matches!(&planned.data, OrchestrationEventData::PlanCreated { tasks, .. } if tasks.len() == task_count)
    );
    reservation
}

async fn assert_seed(
    fixture: &Fixture,
    before: &Selection,
    inventory: &Inventory,
    seed_id: &str,
    count: usize,
) {
    let seed = frozen_binding(fixture, SEED, count).await;
    assert_eq!(seed.run_id, seed_id);
    before.assert_binding(&seed, count);
    assert_eq!(
        before.authority["accepted_runs"].as_object().unwrap().len(),
        1
    );
    assert_eq!(before.fold.runs.len(), 1);
    assert_eq!(before.fold.tasks.len(), count);
    assert!(!before.fold.dispatch_outbox.is_empty());
    let receipts = before.authority["receipts"].as_object().unwrap();
    assert_eq!(receipts.len(), 1);
    let receipt = &receipts[CLAIM];
    let dispatch = receipt["dispatch"]["dispatch_id"].as_str().unwrap();
    assert_eq!(before.fold.dispatch_outbox[dispatch].run_id, seed.run_id);
    assert!(receipt["generation"].is_u64());
    assert_eq!(
        before.authority["permits"],
        json!([receipt["generation"], null])
    );
    inventory.assert_staged_since(&Inventory::default(), &[&seed]);
}

async fn keyed_post(router: &Router, user: &str, key: &str) -> (StatusCode, Value) {
    call(
        router,
        Method::POST,
        RUNS,
        user,
        Some(key),
        json!({"selection": ["proof/alpha"]}),
    )
    .await
}

fn assert_refused((status, body): &(StatusCode, Value)) {
    assert_eq!(*status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "CONFLICT");
    assert_eq!(body["message"], "local workspace task budget exhausted");
    assert_eq!(
        body["details"]["conflictType"],
        "WORKSPACE_TASK_BUDGET_EXHAUSTED"
    );
}

#[tokio::test]
async fn known_full_workspace_rejects_fresh_keys_before_any_staging() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let seed_id = seed_workspace(&router, &user, CAP).await;
    let before = Selection::read(&fixture).await;
    let inventory = Inventory::read(&fixture).await;
    assert_seed(&fixture, &before, &inventory, &seed_id, CAP).await;

    for key in [LOSER, LOSER, "a-different-key"] {
        let refusal = keyed_post(&router, &user, key).await;
        assert_refused(&refusal);
        assert_eq!(refusal.1["details"]["admissionStage"], "PREFLIGHT");
        assert!(refusal.1["details"].get("runId").is_none());
        assert_eq!(Selection::read(&fixture).await, before);
        assert_eq!(Inventory::read(&fixture).await, inventory);
    }

    // A fresh snapshot would fail later on this deliberately unmapped pilot.
    // Capacity must refuse before that owner is asked to retain any input.
    let mut pinned = manifest();
    pinned["codeVersionId"] = json!("pilot-fixture-v2");
    pinned["assets"][0]["io"] = json!({"managedDeltaSnapshot": {
        "tableId": "00000000-0000-4000-8000-000000000010",
        "deltaVersion": 0, "expectedSnapshotId": "b".repeat(64)
    }});
    let (status, body) = call(&router, Method::POST, MANIFESTS, &user, None, pinned).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let before_pin = Inventory::read(&fixture).await;
    let refusal = keyed_post(&router, &user, "new-pin").await;
    assert_refused(&refusal);
    assert_eq!(refusal.1["details"]["admissionStage"], "PREFLIGHT");
    assert_eq!(Inventory::read(&fixture).await, before_pin);
}

async fn assert_race_replay(router: &Router, user: &str, winner: &RunKeyReservation) {
    let (status, replay) = keyed_post(router, user, WINNER).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["created"], false);
    assert_eq!(replay["runId"], winner.run_id);
    assert_eq!(replay["planId"], winner.plan_id);
    assert_eq!(replay["createdAt"], json!(winner.created_at));
    assert_eq!(replay["state"], "RUNNING");
    assert!(replay.get("stateUnavailable").is_none());

    let (status, conflict) = call(
        router,
        Method::POST,
        RUNS,
        user,
        Some(WINNER),
        json!({"selection": ["proof/task_2"]}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["code"], "CONFLICT");
    let details = &conflict["details"];
    assert_eq!(details["conflictType"], "RUN_KEY_FINGERPRINT_MISMATCH");
    assert_eq!(details["runKey"], WINNER);
    assert_eq!(details["existingRunId"], winner.run_id);
    assert_eq!(details["existingPlanId"], winner.plan_id);
    assert_eq!(
        details["existingFingerprint"],
        json!(winner.request_fingerprint)
    );
    assert!(details["requestedFingerprint"].is_string());
    assert_ne!(
        details["requestedFingerprint"],
        details["existingFingerprint"]
    );
}

fn assert_one_more_selected(
    before: &Selection,
    after: &Selection,
    winner: &RunKeyReservation,
    loser: &RunKeyReservation,
) {
    assert_ne!(after.pointer, before.pointer);
    after.assert_binding(winner, 1);
    after.assert_unselected(loser);
    let mut prior_bindings = after.authority["accepted_runs"]
        .as_object()
        .unwrap()
        .clone();
    prior_bindings.remove(&winner.run_id).unwrap();
    assert_eq!(
        &prior_bindings,
        before.authority["accepted_runs"].as_object().unwrap()
    );
    assert_eq!(after.authority["receipts"], before.authority["receipts"]);
    assert_eq!(after.authority["permits"], before.authority["permits"]);
    assert_eq!(after.fold.dispatch_outbox, before.fold.dispatch_outbox);
    assert_eq!(after.fold.runs.len(), before.fold.runs.len() + 1);
    assert_eq!(after.fold.tasks.len(), CAP);
    for (key, row) in &before.fold.runs {
        assert_eq!(&after.fold.runs[key], row);
    }
    for (key, row) in &before.fold.tasks {
        assert_eq!(&after.fold.tasks[key], row);
    }
}

#[tokio::test]
async fn keyed_capacity_refusal_race_selects_one_binding_for_last_slot() {
    let fixture = Fixture::new();
    let router = fixture.router(true);
    let user = jwt(WORKSPACE);
    let seed_id = seed_workspace(&router, &user, CAP - 1).await;
    let before = Selection::read(&fixture).await;
    let inventory = Inventory::read(&fixture).await;
    assert_seed(&fixture, &before, &inventory, &seed_id, CAP - 1).await;

    let first = PausedSubmission::start(&fixture, &router, &user, LOSER).await;
    let second = PausedSubmission::start(&fixture, &router, &user, WINNER).await;
    let loser = frozen_binding(&fixture, LOSER, 1).await;
    let winner = frozen_binding(&fixture, WINNER, 1).await;
    assert_ne!(winner.run_id, loser.run_id);
    assert_eq!(Selection::read(&fixture).await, before);
    let staged = Inventory::read(&fixture).await;
    assert_eq!(staged.flow, inventory.flow);
    staged.assert_staged_since(&inventory, &[&winner, &loser]);

    let (status, created) = second.finish().await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["created"], true);
    assert_eq!(created["runId"], winner.run_id);
    assert_eq!(created["planId"], winner.plan_id);
    let selected = Selection::read(&fixture).await;
    assert_one_more_selected(&before, &selected, &winner, &loser);
    let published = Inventory::read(&fixture).await;
    assert_eq!(published.keys, staged.keys);
    assert_eq!(published.plans, staged.plans);

    let refusal = first.finish().await;
    assert_refused(&refusal);
    let details = &refusal.1["details"];
    assert_eq!(details["admissionStage"], "RESERVED_UNSELECTED");
    assert_eq!(details["runId"], loser.run_id);
    assert_eq!(details["planId"], loser.plan_id);
    assert_eq!(Selection::read(&fixture).await, selected);
    assert_eq!(Inventory::read(&fixture).await, published);
    // A preflight is not a reservation. Both raced through it, so the losing
    // candidate must retain its original binding, even across a restart.
    drop(router);
    let router = fixture.router(true);
    let retry = keyed_post(&router, &user, LOSER).await;
    assert_refused(&retry);
    assert_eq!(retry.1["details"], *details);
    assert_race_replay(&router, &user, &winner).await;
    // If the winner races the API's reservation lookup, it needs a keyed retry,
    // never a false terminal refusal or a second candidate.
    fixture
        .backend
        .miss_next_reservation_read
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, _) = keyed_post(&router, &user, WINNER).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_race_replay(&router, &user, &winner).await;
    assert_eq!(Selection::read(&fixture).await, selected);
    assert_eq!(Inventory::read(&fixture).await, published);
}
