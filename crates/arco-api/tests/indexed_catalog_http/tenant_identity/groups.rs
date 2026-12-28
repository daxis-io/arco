//! Tenant admission, publication and disclosure are distinct barriers even
//! when several catalog commands share the same conditional HEAD write.

use super::*;
use arco_catalog::CatalogError;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::catalog_authority::IndexedCatalog;
use arco_uc::MetastorePermissionSource;
use arco_uc::permissions::{CompiledPermissionSource, RequestMarker};
use serde_json::value::RawValue;

type Outcome = arco_catalog::Result<Box<RawValue>>;

async fn group(
    catalog: &IndexedCatalog,
    source: &MetastorePermissionSource,
    commands: &[(&str, &str, &str)],
) -> Vec<Outcome> {
    let keys: Vec<_> = commands.iter().map(|(_, label, _)| key(label)).collect();
    let inputs = commands
        .iter()
        .zip(&keys)
        .map(|(&(subject, _, name), key)| {
            let caller =
                CatalogCaller::new(subject, scope(), Some(IdentityBinding::new(ISSUER, "sub")));
            (name, caller, key.as_str())
        })
        .collect();
    let marker = &RequestMarker::default();
    let answers = Box::pin(
        catalog.benchmark_catalog_group(inputs, |scope, pin| async move {
            source.enforcing_for_request(&scope, &pin, marker).await
        }),
    )
    .await
    .unwrap();
    assert_eq!(answers.len(), commands.len());
    answers
}

fn forbidden(outcome: &Outcome) {
    assert!(
        matches!(
            outcome,
            Err(CatalogError::RequestFailed {
                http_status: 403,
                ..
            })
        ),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn lost_group_reply_recovers_only_selected_commands_and_replays_after_reopen() {
    let store = Metastore::registered(true).await;
    let (catalog, source) = Box::pin(publication(&store)).await;
    let before = store.cells().await.len();
    // ADMIN is a stable ID, not a bound subject. The two valid subjects can
    // independently use the same client key, even inside this one revision.
    let commands = [
        (SUBJECT, "shared", "sales"),
        (ADMIN, "shared", "sales"),
        (SUBJECT, "shared", "sales"),
        (SUBJECT, "shared", "other"),
        ("tenant-login", "taken", "sales"),
        ("tenant-login", "shared", "inventory"),
    ];
    store.take_calls();
    store.data.arm(Fault::LostAnswer);
    let answers = group(&catalog, &source, &commands).await;
    assert_eq!(store.take_calls().0.put, 1);
    forbidden(&answers[1]);
    assert_eq!(
        answers[0].as_ref().unwrap().get(),
        answers[2].as_ref().unwrap().get()
    );
    assert!(matches!(
        answers[3],
        Err(CatalogError::PreconditionFailed { .. })
    ));
    assert!(matches!(
        answers[4],
        Err(CatalogError::AlreadyExists { .. })
    ));

    let head = store.head_version().await;
    let cells = store.cells().await;
    // Exactly one catalog, name, guard, receipt and audit per selected create.
    assert_eq!(cells.len(), before + 10);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
    let reopened = store.tenant_server().await;
    store.take_calls();
    for (slot, index, principal) in [(0, 0, ADMIN), (1, 5, TENANT_ADMIN)] {
        let (subject, label, name) = commands[index];
        let replay = create(&reopened, subject, label, name).await;
        assert_eq!(replay.status, StatusCode::CREATED, "{}", replay.body);
        assert_eq!(replay.raw, answers[index].as_ref().unwrap().get());
        assert_eq!(replay.body["name"], name);
        let id = replay.body["id"].as_str().unwrap();
        assert_eq!(cells[&format!("guard/1/{id}")]["owner"], principal);
        assert_eq!(audit[slot]["principal"], principal);
        assert_eq!(audit[slot]["receipt"], key(label));
        assert_eq!(audit[slot]["identity"], "3");
    }
    assert_eq!(
        create(&reopened, ADMIN, "shared", "sales").await.status,
        StatusCode::FORBIDDEN
    );
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
}

#[tokio::test]
async fn disable_during_lost_reply_proof_withholds_only_the_disabled_members_answers() {
    let store = Metastore::registered(true).await;
    let (catalog, source) = Box::pin(publication(&store)).await;
    let commands = [
        (SUBJECT, "k1", "sales"),
        ("tenant-login", "k2", "inventory"),
        (SUBJECT, "k1", "sales"),
    ];
    let (arrived, resume) = store.data.arm_paused(Fault::LostAnswerPauseProof);
    let mut pending = Box::pin(group(&catalog, &source, &commands));
    tokio::select! {
        reached = arrived => reached.unwrap(),
        answer = &mut pending => panic!("missed group recovery: {answer:?}"),
    }
    let head = store.head_version().await;
    store.disable().await;
    store.take_calls();
    resume.send(()).unwrap();
    let answers = pending.await;
    for index in [0, 2] {
        assert!(matches!(
            answers[index],
            Err(CatalogError::AmbiguousAuthorityOutcome { .. })
        ));
    }

    // The settled group is durable. Later attempts are ordinary replays,
    // so the disabled subject sees a definite denial, including its duplicate.
    let replay = group(&catalog, &source, &commands).await;
    forbidden(&replay[0]);
    forbidden(&replay[2]);
    assert_eq!(
        answers[1].as_ref().unwrap().get(),
        replay[1].as_ref().unwrap().get()
    );
    store.assert_read_only();
    assert_eq!(store.head_version().await, head);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (2, 2));
    assert_eq!(audit[0]["principal"], ADMIN);
    assert_eq!(audit[1]["principal"], TENANT_ADMIN);
    assert!(audit.iter().all(|row| row["identity"] == "3"));
}

#[tokio::test]
async fn disable_fence_forces_readmission_and_releases_the_losing_groups_name() {
    let store = Metastore::registered(true).await;
    let (catalog, source) = Box::pin(publication(&store)).await;
    // The second create initially conflicts with the first staged name.
    // It must win on retry once the disabled caller loses admission.
    let commands = [(SUBJECT, "k1", "sales"), ("tenant-login", "k2", "sales")];
    let (arrived, resume) = store.data.arm_paused(Fault::Delay);
    let mut pending = Box::pin(group(&catalog, &source, &commands));
    tokio::select! {
        reached = arrived => reached.unwrap(),
        answer = &mut pending => panic!("missed group CAS: {answer:?}"),
    }
    let revision = store.disable().await;
    let fence = store
        .change_identity(IdentityCommand::AdvanceDisable {
            id: ADMIN.into(),
            revision,
        })
        .await;
    assert!(!fence.pending);
    let before = store.cells().await.len();
    resume.send(()).unwrap();
    let answers = pending.await;
    forbidden(&answers[0]);
    let created: Value = serde_json::from_str(answers[1].as_ref().unwrap().get()).unwrap();
    assert_eq!(created["name"], "sales");
    let id = created["id"].as_str().unwrap();
    let cells = store.cells().await;
    assert_eq!(cells.len(), before + 5);
    assert_eq!(cells[&format!("guard/1/{id}")]["owner"], TENANT_ADMIN);
    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (1, 1));
    assert_eq!(audit[0]["principal"], TENANT_ADMIN);
    assert_eq!(audit[0]["receipt"], key("k2"));
    assert_eq!(audit[0]["identity"], fence.revision.to_string());
}

#[derive(serde::Serialize)]
struct Cost {
    mode: publication::Mode,
    width: usize,
    calls: u32,
    steps: u32,
    identity_heads: u32,
    puts: u32,
    put_bytes: usize,
}

async fn measure(mode: publication::Mode, width: usize) -> Cost {
    use crate::publication::{Mode, execute as submit};
    let store = Metastore::registered(true).await;
    let (catalog, source) = Box::pin(publication(&store)).await;
    let seed = submit(&catalog, &source, Mode::Direct, &["seed".into()]).await;
    assert!(seed.responses.first().unwrap().is_some());
    let names: Vec<_> = (0..width).map(|i| format!("new{i}")).collect();

    store.take_calls();
    store.data.identity_heads.store(0, Ordering::Relaxed);
    store.data.steps.take();
    store.data.put_bytes.store(0, Ordering::Relaxed);
    let sample = submit(&catalog, &source, mode, &names).await;
    let (data, registry) = store.take_calls();
    let calls = data.total() + registry.total();
    let depth = store.data.steps.take();
    let identity = store.data.identity_heads.load(Ordering::Relaxed);
    let bytes = store.data.put_bytes.load(Ordering::Relaxed);
    assert_eq!(registry.put + registry.list + data.list, 0);
    assert_eq!(sample.responses.len(), width);
    assert!(sample.responses.iter().all(Option::is_some));
    if width == 1 {
        assert_eq!((calls, data.put, identity), (15, 1, 2));
        assert!(depth <= 6);
    }

    let (audit, receipts) = store.selected().await;
    assert_eq!((audit.len(), receipts), (width + 1, width + 1));
    let server = store.tenant_server().await;
    store.take_calls();
    for (name, response) in names.iter().zip(sample.responses) {
        let replay = create(&server, SUBJECT, name, name).await;
        assert_eq!(replay.status, StatusCode::CREATED);
        assert_eq!(replay.raw, response.unwrap());
        assert_eq!(replay.body.get("name").unwrap(), name);
    }
    store.assert_read_only();
    Cost {
        mode,
        width,
        calls,
        steps: depth,
        identity_heads: identity,
        puts: data.put,
        put_bytes: bytes,
    }
}

#[tokio::test]
async fn grouped_publication_preserves_singleton_budget_and_amortizes_writes() {
    use crate::publication::Mode;
    for width in [1, 2, 4, 8, 16] {
        let serial = Box::pin(measure(Mode::Serial, width)).await;
        let grouped = Box::pin(measure(Mode::Grouped, width)).await;
        for cost in [&serial, &grouped] {
            println!("{}", json!(cost));
        }
        if width > 1 {
            assert!(grouped.calls < serial.calls);
            assert!(grouped.puts < serial.puts);
            assert!(grouped.put_bytes < serial.put_bytes);
        }
    }
}
