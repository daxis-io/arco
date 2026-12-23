// Acceptance row 3 for the durable-wake draft, across real OS processes. Process A accepts
// one keyed run and parks inside the storage write that selects its publication; the parent
// kills it with SIGKILL before any reply, lease release or arm. The parent then reads the
// selected state with no live writer. Fresh processes with the same configuration recover
// the pending obligation from selected state alone. No provider arm, delivery or
// acknowledgement exists or runs here.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use arco_core::LockInfo;
use arco_flow::orchestration::worker_pull::{PullError, WorkerPull};
use tokio::process::Command;

use super::selected_terminal::persistent_flow_backend::PersistentFlowBackend;
use super::*;

const ACTOR_DIR: &str = "ARCO_WAKE_RESTART_ACTOR_DIR";
const ACTOR_PHASE: &str = "ARCO_WAKE_RESTART_ACTOR_PHASE";
const KEY: &str = "durable-wake-process-restart";
const CUT: &str = "accept.cut";
const NEVER_SELECTED: &str = "selected worker-pull wake revision was never selected";
const CONFIG_CHANGED: &str = "worker-pull host configuration changed";

// The single-owner disk store, plus the bounded versioned read that pointer claims need and
// the injected cut for process A.
struct DiskStore {
    inner: PersistentFlowBackend,
    cut: Option<PathBuf>,
    armed: AtomicBool,
}

impl DiskStore {
    fn open(dir: &Path, cut: Option<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            inner: PersistentFlowBackend::open(&dir.join("flow.json")).unwrap(),
            cut,
            armed: AtomicBool::new(false),
        })
    }

    fn pointer_key() -> String {
        format!(
            "{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}/{}",
            orchestration_manifest_pointer_path()
        )
    }

    // Publishes the cut marker, then blocks the runtime thread for good. The parent kills
    // this process once it sees the marker, so no reply, lease release or arm follows.
    fn park_after_selection(marker: &Path, version: &str) -> ! {
        let receipt = json!({
            "pid": std::process::id(),
            "path": Self::pointer_key(),
            "version": version,
            "precondition": "MatchesVersion",
        });
        let temp = marker.with_extension("tmp");
        std::fs::write(&temp, receipt.to_string()).unwrap();
        std::fs::rename(temp, marker).unwrap();
        loop {
            std::thread::park();
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for DiskStore {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        // One process owns the store at a time and every write takes a new store-wide
        // version, so equal versions around the read bind these bytes to that version.
        let meta = self
            .inner
            .head(path)
            .await?
            .ok_or_else(|| arco_core::Error::NotFound(path.to_owned()))?;
        let bytes = self.inner.get(path).await?;
        let after = self.inner.head(path).await?;
        if after.is_none_or(|after| after.version != meta.version)
            || u64::try_from(bytes.len()).ok() != Some(meta.size)
        {
            return Err(arco_core::Error::storage(
                "disk object changed during a bounded read",
            ));
        }
        if bytes.len() > max_bytes {
            return Err(arco_core::Error::storage(
                "object exceeds bounded read limit",
            ));
        }
        Ok((bytes, meta))
    }

    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        // A claim CAS keeps the stored logical pointer; only the selection write changes it.
        let selection = self.armed.load(Ordering::SeqCst)
            && path == Self::pointer_key()
            && self
                .inner
                .get(path)
                .await
                .is_ok_and(|stored| logical_pointer(&stored) != logical_pointer(&data));
        // The selection must be a conditional CAS. An unconditional write fails here, before it
        // applies, instead of reaching the cut.
        assert!(
            !selection || matches!(condition, WritePrecondition::MatchesVersion(_)),
            "the selecting pointer write is not a conditional CAS: {condition:?}"
        );
        let result = self.inner.put(path, data, condition).await?;
        if selection && let (Some(marker), WriteResult::Success { version }) = (&self.cut, &result)
        {
            Self::park_after_selection(marker, version);
        }
        Ok(result)
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn scoped(store: Arc<DiskStore>) -> arco_core::ScopedStorage {
    arco_core::ScopedStorage::new(store, TENANT, WORKSPACE)
        .unwrap()
        .with_storage_prefix(PREFIX)
        .unwrap()
}

fn scope() -> String {
    format!("{PREFIX}/tenant={TENANT}/workspace={WORKSPACE}")
}

fn lock_key() -> String {
    format!("{PREFIX}/{}", orchestration_compaction_lock_path())
}

async fn inventory(store: &DiskStore) -> BTreeMap<String, String> {
    store
        .list("")
        .await
        .unwrap()
        .into_iter()
        .map(|meta| (meta.path, meta.version))
        .collect()
}

fn changed_paths(
    before: &BTreeMap<String, String>,
    after: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .cloned()
        .collect()
}

fn report(stage: &str, event: &Value) {
    // Libtest does not capture direct writes, so the hosted job log keeps these lines.
    writeln!(
        std::io::stdout().lock(),
        "wake-process-restart {stage} {event}"
    )
    .unwrap();
}

async fn submit_keyed(router: &Router, user: &str) -> Value {
    let submission = json!({"selection": ["proof/alpha"]});
    let (status, body) = call(router, Method::POST, RUNS, user, Some(KEY), submission).await;
    json!({"status": status.as_u16(), "body": body})
}

// The selected logical pointer and the manifest that it names, read straight from the store.
async fn selected_manifest(store: &DiskStore) -> (Value, Value) {
    let pointer = logical_pointer(&store.get(&DiskStore::pointer_key()).await.unwrap());
    let key = format!("{}/{}", scope(), pointer["manifest_path"].as_str().unwrap());
    let manifest: Value = serde_json::from_slice(&store.get(&key).await.unwrap()).unwrap();
    assert_eq!(manifest["manifest_id"], pointer["manifest_id"]);
    (pointer, manifest)
}

// Lists the pending wakes through the production discovery, `WorkerPull::pending_wakes`.
// It validates the authority, the binding and the selection proof, and it takes no lock or
// claim. Its result omits the selected revision, the plan digest and the acceptance event,
// so they come from the selected manifest. The selection must not move across the call, so
// those values belong to the revision that the discovery validated.
async fn discover(host: &WorkerPull, store: &DiskStore) -> Value {
    let (pointer, _) = selected_manifest(store).await;
    let listed = Box::pin(host.pending_wakes()).await;
    let (after, manifest) = selected_manifest(store).await;
    assert_eq!(after, pointer, "the selection moved during discovery");
    let wakes = match listed {
        Ok(wakes) => wakes,
        Err(PullError::Conflict(message)) => return json!({"conflict": message}),
        Err(error) => panic!("wake discovery failed: {error}"),
    };
    let accepted = &manifest["worker_pull"]["accepted_runs"];
    let wakes: Vec<Value> = wakes
        .into_iter()
        .map(|wake| {
            let identity = &accepted[wake.run_id.as_str()];
            let stored = &identity["wake"];
            assert_eq!(
                (wake.tenant.as_str(), wake.workspace.as_str()),
                (TENANT, WORKSPACE)
            );
            assert_eq!(identity["plan_id"], wake.plan_id);
            assert_eq!(stored["generation"], wake.generation);
            assert_eq!(stored["delivery_id"], wake.delivery_id);
            assert_eq!(stored["acceptance_revision"], wake.acceptance_revision);
            assert_eq!(stored["pending"], true);
            json!({
                "tenant": wake.tenant,
                "workspace": wake.workspace,
                "run_id": wake.run_id,
                "plan_id": wake.plan_id,
                "plan_sha256": identity["sha256"],
                "generation": wake.generation,
                "delivery_id": wake.delivery_id,
                "acceptance_event_id": stored["acceptance_event_id"],
                "acceptance_revision": wake.acceptance_revision,
                "pending": stored["pending"],
                // Absent until a delivery acknowledges the wake.
                "acknowledgement": stored.get("acknowledgement"),
            })
        })
        .collect();
    json!({"revision": manifest["revision_ulid"], "wakes": wakes})
}

#[tokio::test]
#[ignore = "child actor for durable_wake_pending_obligation_survives_process_restart"]
async fn wake_restart_actor() {
    let dir = PathBuf::from(std::env::var_os(ACTOR_DIR).unwrap());
    let phase = std::env::var(ACTOR_PHASE).unwrap();
    let accepting = phase == "accept";
    let store = DiskStore::open(&dir, accepting.then(|| dir.join(CUT)));
    let config = dir.join(if phase == "rekeyed" {
        "pilot-rekeyed.json"
    } else {
        "pilot.json"
    });
    let server = pilot_server(Some(config.as_path()), store.clone());
    let router = server.test_router();
    let user = jwt(WORKSPACE);
    if accepting {
        let (status, body) = call(&router, Method::POST, MANIFESTS, &user, None, manifest()).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        store.armed.store(true, Ordering::SeqCst);
        // The selection write parks this process, so a reply here means the cut was missed.
        let reply = submit_keyed(&router, &user).await;
        std::fs::write(dir.join("accept.reply"), reply.to_string()).unwrap();
        return;
    }
    let (_, pilot) =
        crate::worker_pull_pilot::WorkerPullPilot::load(&config, store.clone(), server.config())
            .unwrap();
    let before = discover(&pilot.host, &store).await;
    let reply = submit_keyed(&router, &user).await;
    let after = discover(&pilot.host, &store).await;
    let receipt = json!({
        "pid": std::process::id(),
        "before": before,
        "reply": reply,
        "after": after,
    });
    std::fs::write(dir.join(format!("{phase}.json")), receipt.to_string()).unwrap();
}

fn pid(receipt: &Value) -> u32 {
    u32::try_from(receipt["pid"].as_u64().unwrap()).unwrap()
}

fn spawn(dir: &Path, phase: &str) -> tokio::process::Child {
    let module = module_path!().split_once("::").unwrap().1;
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::wake_restart_actor"),
        ])
        .env(ACTOR_DIR, dir)
        .env(ACTOR_PHASE, phase)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn actor(dir: &Path, phase: &str) -> Value {
    let output = tokio::time::timeout(Duration::from_mins(1), spawn(dir, phase).wait_with_output())
        .await
        .expect("wake restart actor must exit")
        .unwrap();
    assert!(
        output.status.success(),
        "{phase}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: Value =
        serde_json::from_slice(&std::fs::read(dir.join(format!("{phase}.json"))).unwrap()).unwrap();
    assert_ne!(receipt["pid"], std::process::id());
    receipt
}

fn seed(dir: &Path) {
    let mut config: Value =
        serde_json::from_slice(&std::fs::read(pilot_config_file().path()).unwrap()).unwrap();
    config["durableWakeDraft"] = json!(true);
    std::fs::write(dir.join("pilot.json"), config.to_string()).unwrap();
    // Same configuration under another claim key, which keys the configuration identity,
    // the binding MAC and the selection proof.
    config["host"]["claimKey"] = json!(vec![11_u8; 32]);
    std::fs::write(dir.join("pilot-rekeyed.json"), config.to_string()).unwrap();
    // The API-owned provisioning helper, as the in-memory fixture uses.
    crate::orchestration_compaction::provision_test_workspace(&scoped(DiskStore::open(dir, None)))
        .unwrap();
}

// Runs process A until its selection write applies, then kills it with SIGKILL.
async fn interrupted_acceptance(dir: &Path) -> (u32, Value) {
    let mut child = spawn(dir, "accept");
    let pid = child.id().unwrap();
    let marker = dir.join(CUT);
    let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
    while !marker.is_file() {
        if let Some(status) = child.try_wait().unwrap() {
            let output = child.wait_with_output().await.unwrap();
            panic!(
                "accepting actor exited before the cut: {status}\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "accepting actor never reached the cut"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The actor is parked inside the selection write, so SIGKILL ends it with no unwinding.
    child.start_kill().unwrap();
    let output = child.wait_with_output().await.unwrap();
    assert_eq!(output.status.signal(), Some(9), "{:?}", output.status);
    assert!(!dir.join("accept.reply").exists(), "process A replied");
    let cut: Value = serde_json::from_slice(&std::fs::read(marker.as_path()).unwrap()).unwrap();
    assert_eq!(cut["pid"], pid);
    assert_eq!(cut["path"], DiskStore::pointer_key());
    assert_eq!(cut["precondition"], "MatchesVersion");
    (pid, cut)
}

// What the reader saw before any restart, for the comparisons after each process.
struct Captured {
    inventory: BTreeMap<String, String>,
    pointer: Value,
    lease_sequence: u64,
    acquisition_id: Value,
    manifest_key: String,
    manifest: Bytes,
    discovery: Value,
    run_id: String,
    plan_id: String,
}

// Reads the selected state with no live writer, before any restart.
async fn read_selected(dir: &Path, cut: &Value) -> (Captured, RunKeyReservation, Value) {
    let store = DiskStore::open(dir, None);
    let inventory = inventory(&store).await;
    let pointer_key = DiskStore::pointer_key();
    // Process A was parked right after this exact pointer version applied.
    assert_eq!(cut["version"], inventory[&pointer_key]);
    let pointer_bytes = store.get(&pointer_key).await.unwrap();
    assert_claim(&pointer_bytes);
    let pointer = logical_pointer(&pointer_bytes);
    let envelope: Value = serde_json::from_slice(&pointer_bytes).unwrap();
    let manifest_key = format!("{}/{}", scope(), pointer["manifest_path"].as_str().unwrap());
    let manifest_bytes = store.get(&manifest_key).await.unwrap();
    let manifest: Value = serde_json::from_slice(&manifest_bytes).unwrap();
    assert_eq!(manifest["manifest_id"], pointer["manifest_id"]);
    let reservation = get_reservation(&scoped(store.clone()), KEY)
        .await
        .unwrap()
        .unwrap();
    // Process A died holding the lease that its pointer claim names.
    let lock_bytes = store.get(&lock_key()).await.unwrap();
    let lock: LockInfo = serde_json::from_slice(&lock_bytes).unwrap();
    assert_eq!(envelope["claim"]["lease_sequence"], lock.sequence_number);
    // The lock record names the same acquisition as the pointer claim, not only its sequence.
    let lock_record: Value = serde_json::from_slice(&lock_bytes).unwrap();
    assert!(
        lock_record["acquisitionId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(
        lock_record["acquisitionId"],
        envelope["claim"]["acquisition_id"]
    );
    assert!(
        !lock.is_expired(),
        "process A's lease ended before the reader"
    );
    let captured = Captured {
        inventory,
        pointer,
        lease_sequence: lock.sequence_number,
        acquisition_id: envelope["claim"]["acquisition_id"].clone(),
        manifest_key,
        manifest: manifest_bytes,
        discovery: Value::Null,
        run_id: reservation.run_id.clone(),
        plan_id: reservation.plan_id.clone(),
    };
    (captured, reservation, manifest)
}

// Checks the selected wake against the reservation and the persisted plan, then validates it
// with the same configuration through the production read-only discovery, which takes no
// lock or claim.
async fn capture_selected(dir: &Path, cut: &Value) -> Captured {
    let (mut captured, reservation, manifest) = read_selected(dir, cut).await;
    let store = DiskStore::open(dir, None);
    let run_id = reservation.run_id.as_str();
    let authority = &manifest["worker_pull"];
    assert_eq!(authority["accepted_runs"].as_object().unwrap().len(), 1);
    let identity = &authority["accepted_runs"][run_id];
    let wake = &identity["wake"];
    let plan_key = format!("{}/accepted_plans/{}.json", scope(), reservation.plan_id);
    let digest = hex::encode(Sha256::digest(store.get(&plan_key).await.unwrap()));
    assert_eq!(
        reservation.accepted_plan_sha256.as_deref(),
        Some(digest.as_str())
    );
    assert_eq!(identity["plan_id"], reservation.plan_id);
    assert_eq!(identity["sha256"], digest);
    assert_eq!(identity["wake_marked"], true);
    assert_eq!(wake["generation"], 1);
    assert_eq!(wake["delivery_id"], format!("wake:{run_id}:1"));
    assert_eq!(wake["acceptance_event_id"], reservation.event_id);
    assert_eq!(wake["pending"], true);
    assert!(wake.get("acknowledgement").is_none(), "{wake}");
    // Process A stamped this revision itself, so its proof is still the candidate proof.
    assert_eq!(wake["acceptance_revision"], manifest["revision_ulid"]);
    assert!(wake["binding_mac"].is_string());
    assert!(authority["wake_selections"][run_id].is_string());
    let fold = Box::pin(load_selected_fold(scoped(store.clone())))
        .await
        .unwrap();
    assert_eq!(manifest["revision_ulid"], fold.revision_ulid);
    assert!(
        fold.fold_capabilities
            .contains(WORKER_PULL_IMMEDIATE_WAKE_V1)
    );
    assert!(fold.has_one_ready_task());
    assert_eq!((fold.timer_count(), fold.dispatch_count()), (0, 0));
    let (_, pilot) = crate::worker_pull_pilot::WorkerPullPilot::load(
        &dir.join("pilot.json"),
        store.clone(),
        &Config::default(),
    )
    .unwrap();
    captured.discovery = json!({
        "revision": manifest["revision_ulid"],
        "wakes": [{
            "tenant": TENANT,
            "workspace": WORKSPACE,
            "run_id": run_id,
            "plan_id": reservation.plan_id,
            "plan_sha256": digest,
            "generation": 1,
            "delivery_id": wake["delivery_id"],
            "acceptance_event_id": reservation.event_id,
            "acceptance_revision": manifest["revision_ulid"],
            "pending": true,
            "acknowledgement": null,
        }],
    });
    assert_eq!(discover(&pilot.host, &store).await, captured.discovery);
    assert_eq!(
        inventory(&store).await,
        captured.inventory,
        "the reader wrote"
    );
    report(
        "selected-before-restart",
        &json!({
            "reader": "parent test process; process A dead; no lock or claim taken",
            "manifestId": manifest["manifest_id"],
            "discovery": captured.discovery,
            "pointerClaimLeaseSequence": captured.lease_sequence,
            "lockLeaseLive": true,
            "selectionProof": "candidate proof, verified by validate_wakes in pending_wakes",
            "readyTasks": 1, "timers": 0, "dispatches": 0, "readerWrites": 0,
        }),
    );
    captured
}

// Waits out process A's lease. Nothing deletes or rewrites the dead holder's lock record.
async fn wait_for_dead_lease(dir: &Path) {
    let lock: LockInfo =
        serde_json::from_slice(&DiskStore::open(dir, None).get(&lock_key()).await.unwrap())
            .unwrap();
    let wait = lock.remaining_ttl() + Duration::from_secs(1);
    assert!(wait <= Duration::from_secs(31), "{wait:?}");
    tokio::time::sleep(wait).await;
    assert!(lock.is_expired());
    let waited = u64::try_from(wait.as_millis()).unwrap();
    report("lease-expired", &json!({"waitedMs": waited}));
}

// Checks, after a process exits, that the logical pointer, the selected manifest bytes and
// the projection are unchanged: one ready task, no timer or dispatch. Returns the stored
// pointer envelope.
async fn assert_selection_kept(dir: &Path, captured: &Captured, manifest: &Bytes) -> Value {
    let store = DiskStore::open(dir, None);
    let pointer_bytes = store.get(&DiskStore::pointer_key()).await.unwrap();
    assert_eq!(logical_pointer(&pointer_bytes), captured.pointer);
    assert_eq!(store.get(&captured.manifest_key).await.unwrap(), *manifest);
    let fold = Box::pin(load_selected_fold(scoped(store))).await.unwrap();
    assert!(fold.has_one_ready_task());
    assert_eq!((fold.timer_count(), fold.dispatch_count()), (0, 0));
    serde_json::from_slice(&pointer_bytes).unwrap()
}

fn assert_replayed(captured: &Captured, receipt: &Value) {
    assert_eq!(receipt["before"], captured.discovery);
    assert_eq!(receipt["after"], captured.discovery);
    let reply = &receipt["reply"];
    assert_eq!(reply["status"], 200, "{reply}");
    assert_eq!(reply["body"]["created"], false);
    assert_eq!(reply["body"]["runId"], captured.run_id);
    assert_eq!(reply["body"]["planId"], captured.plan_id);
}

// Process B: the same configuration and claim key, from selected state alone.
async fn assert_recovered(dir: &Path, captured: &Captured) -> u32 {
    let receipt = actor(dir, "recover").await;
    assert_replayed(captured, &receipt);
    let envelope = assert_selection_kept(dir, captured, &captured.manifest).await;
    let claim = &envelope["claim"];
    assert!(claim["lease_sequence"].as_u64().unwrap() > captured.lease_sequence);
    assert_ne!(claim["acquisition_id"], captured.acquisition_id);
    let after = inventory(&DiskStore::open(dir, None)).await;
    let changed = changed_paths(&captured.inventory, &after);
    assert!(changed.contains(&DiskStore::pointer_key()), "{changed:?}");
    assert!(
        changed
            .iter()
            .all(|path| *path == DiskStore::pointer_key() || *path == lock_key()),
        "process B wrote more than its pointer claim and lease: {changed:?}"
    );
    report(
        "recover",
        &json!({
            "pid": receipt["pid"],
            "discoveryBeforeReplay": receipt["before"],
            "discoveryAfterReplay": receipt["after"],
            "armRetryDeliveryId": receipt["before"]["wakes"][0]["delivery_id"],
            "reply": receipt["reply"],
            "pointerClaimLeaseSequence": claim["lease_sequence"],
            "logicalPointerUnchanged": true,
            "selectedManifestUnchanged": true,
            "changedObjects": changed.iter().map(|path| path.trim_start_matches(PREFIX)).collect::<Vec<_>>(),
            "readyTasks": 1, "timers": 0, "dispatches": 0,
        }),
    );
    pid(&receipt)
}

// A fresh process against selected wake evidence without its selection proof, then one
// with another claim key. Both fail closed and leave the selection in place.
async fn assert_fail_closed(dir: &Path, captured: &Captured) -> [u32; 2] {
    let mut tampered: Value = serde_json::from_slice(&captured.manifest).unwrap();
    tampered["worker_pull"]["wake_selections"]
        .as_object_mut()
        .unwrap()
        .remove(&captured.run_id)
        .unwrap();
    let tampered = Bytes::from(serde_json::to_vec(&tampered).unwrap());
    let store = DiskStore::open(dir, None);
    let manifest_key = captured.manifest_key.as_str();
    let put = store.put(manifest_key, tampered.clone(), WritePrecondition::None);
    assert!(matches!(put.await.unwrap(), WriteResult::Success { .. }));
    drop(store);
    let mut pids = [0; 2];
    for (index, (phase, message, manifest)) in [
        ("tampered", NEVER_SELECTED, &tampered),
        ("rekeyed", CONFIG_CHANGED, &captured.manifest),
    ]
    .into_iter()
    .enumerate()
    {
        let receipt = actor(dir, phase).await;
        assert_eq!(receipt["before"], json!({"conflict": message}), "{phase}");
        assert_eq!(receipt["after"], json!({"conflict": message}), "{phase}");
        assert_eq!(receipt["reply"]["status"], 409, "{phase}");
        assert_eq!(receipt["reply"]["body"]["message"], message, "{phase}");
        assert_selection_kept(dir, captured, manifest).await;
        report(
            phase,
            &json!({
                "pid": receipt["pid"],
                "discovery": receipt["before"],
                "replyStatus": 409,
                "replyMessage": message,
                "logicalPointerUnchanged": true,
                "selectedManifestUnchanged": true,
                "dispatches": 0,
            }),
        );
        pids[index] = pid(&receipt);
        if phase == "tampered" {
            let store = DiskStore::open(dir, None);
            let put = store.put(
                manifest_key,
                captured.manifest.clone(),
                WritePrecondition::None,
            );
            assert!(matches!(put.await.unwrap(), WriteResult::Success { .. }));
        }
    }
    pids
}

#[tokio::test]
async fn durable_wake_pending_obligation_survives_process_restart() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    seed(dir);
    let (killed, cut) = interrupted_acceptance(dir).await;
    report(
        "accept-killed",
        &json!({
            "pid": killed,
            "signal": "SIGKILL",
            "cut": "selection pointer CAS applied; parked inside StorageBackend::put before it returned",
            "pointerVersion": cut["version"],
            "reply": null,
        }),
    );
    let captured = capture_selected(dir, &cut).await;
    wait_for_dead_lease(dir).await;
    let recovered = assert_recovered(dir, &captured).await;
    let [tampered, rekeyed] = assert_fail_closed(dir, &captured).await;
    // After the restore, a further fresh process recovers the same obligation.
    let receipt = actor(dir, "recovered").await;
    assert_replayed(&captured, &receipt);
    assert_selection_kept(dir, &captured, &captured.manifest).await;
    let restored = pid(&receipt);
    let pids = BTreeSet::from([
        std::process::id(),
        killed,
        recovered,
        tampered,
        rekeyed,
        restored,
    ]);
    assert_eq!(pids.len(), 6, "{pids:?}");
    report(
        "passed",
        &json!({
            "pids": {
                "parent": std::process::id(), "accept": killed, "recover": recovered,
                "tampered": tampered, "rekeyed": rekeyed, "recovered": restored,
            },
            "replay": receipt["reply"],
        }),
    );
}
