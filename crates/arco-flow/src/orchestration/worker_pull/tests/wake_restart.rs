//! Stop the controller and the wake driver after dispatch selection, before its
//! reply. Cold-start a controller, run a single operator sweep, then cold-start
//! again to prove the terminal receipt and an idle sweep survive process loss.

use super::*;
use crate::orchestration::compactor::RunState;
use axum::{
    extract::Request as HttpRequest,
    middleware::{Next, from_fn},
    response::Response,
};
use std::{
    fs::{self, File},
    io::Write as _,
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::{
    net::TcpListener,
    process::{Child, Command},
    time::{Duration, sleep, timeout},
};

const ACTOR_DIR: &str = "ARCO_PULL_RESTART_DIR";
const ACTOR_STAGE: &str = "ARCO_PULL_RESTART_STAGE";
const ACTOR_PORT: &str = "ARCO_PULL_RESTART_PORT";
const CASE: &str = "operator_repair_launches_one_worker_after_driver_dies_before_receiving_ack";

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn lock_file(dir: &Path) -> File {
    File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("owner.lock"))
        .unwrap()
}

fn disk_host(dir: &Path, origin: &str) -> (File, WorkerPull) {
    // This fixture backend keeps a process-local cache. Never have two
    // processes open it concurrently, including the read-back witnesses.
    let owner = lock_file(dir);
    owner.try_lock().unwrap();
    let disk =
        persistent_flow_backend::PersistentFlowBackend::open(&dir.join("flow.json")).unwrap();
    let storage = ScopedStorage::new(Arc::new(disk), "tenant", "pull").unwrap();
    let mut cfg = config();
    cfg.callback_base_url = format!("{origin}/worker-pull").into();
    let host = WorkerPull::new(storage, cfg)
        .unwrap()
        .with_durable_wake_draft()
        .with_wake_delivery_ready();
    (owner, host)
}

// Markers synchronize fault injection only. No host ever reads an earlier
// host's report to reconstruct its pending work, dispatch or claim.
fn signal(dir: &Path, name: &str, value: &Value) {
    let tmp = dir.join(format!("{name}.tmp"));
    fs::write(&tmp, serde_json::to_vec(value).unwrap()).unwrap();
    fs::rename(tmp, dir.join(name)).unwrap();
}

async fn actor(dir: PathBuf) {
    let stage = std::env::var(ACTOR_STAGE).unwrap();
    let port: u16 = std::env::var(ACTOR_PORT).unwrap().parse().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_owner, host) = disk_host(&dir, &format!("http://{addr}"));
    let mut app = Router::new().nest("/worker-pull", host.router());
    if stage == "initial" {
        assert_eq!(port, 0);
        MicroCompactor::provision_workspace(&host.storage)
            .await
            .unwrap();
        host.activate_wake_delivery().await.unwrap();
        host.accept_plan(&plan("recovery", 1)).await.unwrap();
        let marker = dir.clone();
        app = app.layer(from_fn(move |request: HttpRequest, next: Next| {
            let marker = marker.clone();
            async move {
                let delivery = request.uri().path().ends_with("/wakes/deliver");
                let response = next.run(request).await;
                if delivery && response.status() == StatusCode::OK {
                    signal(&marker, "withheld", &serde_json::json!(200));
                    return std::future::pending::<Response>().await;
                }
                response
            }
        }));
    } else {
        assert_ne!(port, 0);
        assert!(matches!(stage.as_str(), "replacement" | "terminal"));
    }
    let hint = host.wake_repair_plan().await.unwrap();
    signal(
        &dir,
        &stage,
        &serde_json::json!({
            "port":addr.port(), "pid":std::process::id(), "waiting":hint.waiting_dispatches,
            "pending":hint.pending_wakes, "pulls":hint.pull_slots,
            "revision":hint.observed_revision, "pointer":current(&host.storage).await.1,
        }),
    );
    axum::serve(listener, app).await.unwrap();
}

async fn wait_for(dir: &Path, stage: &str, child: &mut Child) -> Value {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("controller exited before {stage}: {status}");
            }
            if let Ok(bytes) = fs::read(dir.join(stage)) {
                return serde_json::from_slice(&bytes).unwrap();
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("controller did not reach the requested cut")
}

async fn launch(dir: &Path, stage: &str, port: u16) -> (Child, Value) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([CASE, "--ignored", "--nocapture"])
        .env_clear()
        .env(ACTOR_DIR, dir)
        .env(ACTOR_STAGE, stage)
        .env(ACTOR_PORT, port.to_string())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let report = wait_for(dir, stage, &mut child).await;
    assert_eq!(report["pid"], child.id().unwrap());
    assert!(matches!(
        lock_file(dir).try_lock(),
        Err(fs::TryLockError::WouldBlock)
    ));
    (child, report)
}

async fn kill(mut child: Child) {
    child.start_kill().unwrap();
    assert_eq!(child.wait().await.unwrap().signal(), Some(9));
}

fn operator(origin: &str) -> Command {
    let worker = fs::canonicalize("tests/fixtures/repair_pull_once.py").unwrap();
    let mut cmd = Command::new("python3");
    cmd.args([
        "-B",
        "examples/operator_owned_worker_pull/repair_and_launch.py",
        "--endpoint",
        origin,
        "--worker",
    ])
    .arg(worker)
    .env("ARCO_PULL_BEARER", config().control_token.expose_str())
    .env("ARCO_FLOW_TENANT_ID", "tenant")
    .env("ARCO_FLOW_WORKSPACE_ID", "pull")
    .env("ARCO_FLOW_WORKER_ID", "left")
    .env(
        "ARCO_FLOW_WORKER_PULL_SESSION_TOKEN",
        config().sessions["left"].expose_str(),
    )
    .env("UNRELATED_SENTINEL", "not for the worker")
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);
    cmd
}

async fn sweep(origin: &str) -> usize {
    let reply = timeout(Duration::from_secs(15), operator(origin).output())
        .await
        .unwrap()
        .unwrap();
    let log = String::from_utf8(reply.stdout).unwrap();
    assert!(reply.status.success(), "operator failed: {log}");
    assert!(!log.contains(config().control_token.expose_str()));
    assert!(!log.contains(config().sessions["left"].expose_str()));
    log.lines()
        .filter(|line| line.contains("worker_start"))
        .count()
}

pub(super) async fn drill() {
    if let Some(dir) = std::env::var_os(ACTOR_DIR) {
        return Box::pin(actor(dir.into())).await;
    }
    let path = std::env::temp_dir().join(format!("flow-restart-{}", Ulid::new()));
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    let temp = Scratch(path);
    let dir = &temp.0;
    let (mut first, seed) = launch(dir, "initial", 0).await;
    assert_eq!(seed["pending"], 1);
    let port = u16::try_from(seed["port"].as_u64().unwrap()).unwrap();
    let origin = format!("http://127.0.0.1:{port}");
    let driver = operator(&origin).spawn().unwrap();
    assert_eq!(wait_for(dir, "withheld", &mut first).await, 200);
    kill(driver).await;
    kill(first).await;

    let (pointer, original) = {
        let (_owner, host) = disk_host(dir, &origin);
        let (unclaimed, dispatched) = selected(&host).await;
        assert!(host.pending_wakes().await.unwrap().is_empty());
        assert!(unclaimed.receipts.is_empty());
        assert_eq!(attempts(&dispatched, "recovery"), [1]);
        let original = dispatched.dispatch_outbox.values().next().unwrap().clone();
        (current(&host.storage).await.1, original)
    };
    let (next, cold) = launch(dir, "replacement", port).await;
    assert_ne!(cold["pid"], seed["pid"]);
    assert_eq!(cold["pointer"], pointer);
    assert_eq!(cold["pending"], 0);
    assert_eq!(cold["waiting"], 1);
    assert_eq!(cold["pulls"], 1);
    assert_eq!(sweep(&origin).await, 1);
    kill(next).await;

    let (last, terminal) = launch(dir, "terminal", port).await;
    assert_ne!(terminal["pid"], cold["pid"]);
    assert_ne!(terminal["pointer"], cold["pointer"]);
    assert_eq!(terminal["waiting"], 0);
    assert_eq!(terminal["pulls"], 0);
    assert_eq!(sweep(&origin).await, 0);
    kill(last).await;

    let (_owner, host) = disk_host(dir, &origin);
    assert_eq!(current(&host.storage).await.1, terminal["pointer"]);
    let (state, fold) = selected(&host).await;
    assert_eq!(fold.runs["recovery"].state, RunState::Succeeded);
    assert_eq!(state.receipts.len(), 1);
    let completed = state.receipts.values().next().unwrap();
    assert_eq!(completed.phase, Phase::Completed);
    assert_eq!(completed.dispatch.attempt_id, original.attempt_id);
    assert_eq!(completed.dispatch.dispatch_id, original.dispatch_id);
    assert_eq!(state.permits, vec![None]);
    writeln!(
        std::io::stdout().lock(),
        "flow-restart {}",
        serde_json::json!({
            "controllers":[seed["pid"], cold["pid"], terminal["pid"]],
            "withheldReply":true, "workerStarts":[1,0], "status":"SUCCEEDED",
            "dispatchId":original.dispatch_id, "attemptId":original.attempt_id,
            "recoveredRevision":cold["revision"], "completedRevision":terminal["revision"],
        })
    )
    .unwrap();
}
